"""The market table: data/interim/markets.parquet, one row per binary market.

Reproduces legacy `load_markets`, `load_event_tags` and `build_market_tokens`
(pmlib/data.py in the paper's code) from the Gamma jsonl.gz files in data/raw/markets/. Each
download run writes new files, so a market can appear in several; its latest `updatedAt` wins.

As in legacy, the first token of `clobTokenIds` is the first outcome, and a token's payoff is its
final `outcomePrices` entry. Unlike legacy, the two payoffs are scaled to sum to 1, as the CTF
contract pays (a numerator over their sum): Gamma reports 14 markets resolved 50-50 as 1/1, which
pay 0.5 each on chain (#76); 1/0, 0/1 and 0.5/0.5 stay as they are, and 0/0 stays 0/0. Unlike
legacy too, open markets stay in, with null payoffs and closing time: which events count as
resolved is decided per output file.

A market's `positionIds` are its token ids in Protocol V2's PositionManager, in the same order
(outcome index 0 is the first). A market that migrates there trades under them on ExchangeV3, so
they link to the market too; on markets created on Protocol V2 they equal `clobTokenIds`.
"""

import os
from pathlib import Path

import polars as pl

from pmskills.config import SAMPLE_START, TAGS_MAIN
from pmskills.paths import DataPaths, fs_now, is_current, start_rebuild

# The fields read from the raw files; the rest of each record is skipped by the parser.
MARKET_SCHEMA: dict[str, pl.DataType] = {
    "id": pl.String(),
    "conditionId": pl.String(),
    "question": pl.String(),
    "slug": pl.String(),
    "volume": pl.String(),
    "createdAt": pl.String(),
    "closedTime": pl.String(),
    "updatedAt": pl.String(),
    "clobTokenIds": pl.String(),
    "positionIds": pl.List(pl.String()),
    "outcomes": pl.String(),
    "outcomePrices": pl.String(),
    "events": pl.List(pl.Struct({"id": pl.String, "title": pl.String, "volume": pl.Float64})),
}
EVENT_SCHEMA: dict[str, pl.DataType] = {
    "id": pl.String(),
    "updatedAt": pl.String(),
    "startDate": pl.String(),
    "endDate": pl.String(),
    "tags": pl.List(pl.Struct({"id": pl.String, "label": pl.String})),
}

# A JSON list of strings, the only content `json_decode` is given: it fails the whole column on
# anything else, where legacy dropped the market.
JSON_STRING = r'"(?:[^"\\]|\\(?:["\\/bfnrt]|u[0-9a-fA-F]{4}))*"'
JSON_STRING_LIST = rf"^\s*\[\s*(?:{JSON_STRING}\s*(?:,\s*{JSON_STRING}\s*)*)?\]\s*$"

# Gamma timestamps: createdAt and updatedAt as 2023-01-02T03:04:05.123456Z, closedTime as
# 2023-01-02 03:04:05.123456+00; the number of decimals varies.
ISO_FORMAT = "%Y-%m-%dT%H:%M:%S%.fZ"
CLOSED_FORMAT = "%Y-%m-%d %H:%M:%S%.f%#z"


def scan_raw(raw_dir: Path, name: str, schema: dict[str, pl.DataType]) -> pl.LazyFrame:
    """The `name` records of every download in `raw_dir`, with the file's rank in time order.

    Files are named by their run's start time, so sorting the names sorts the runs.
    """
    files = sorted(raw_dir.glob(f"{name}_*.jsonl.gz"))
    return pl.concat(
        pl.scan_ndjson(f, schema=schema).with_columns(file=pl.lit(i)) for i, f in enumerate(files)
    )


def latest(records: pl.LazyFrame) -> pl.LazyFrame:
    """The record with the latest `updatedAt` per id; on a tie, the one from the later file."""
    return (
        records.sort(pl.col("updatedAt").str.to_datetime(ISO_FORMAT, time_zone="UTC"), "file")
        .unique("id", keep="last")
        .drop("file")
    )


def json_list(col: str) -> pl.Expr:
    """A JSON-encoded list of strings as a list; null if missing or not such a list."""
    c = pl.col(col)
    return pl.when(c.str.contains(JSON_STRING_LIST)).then(c).str.json_decode(pl.List(pl.String))


def event_tags(events: pl.LazyFrame) -> pl.LazyFrame:
    """Event -> tag labels, one 0/1 flag per main tag, and topic: the last main tag in
    `TAGS_MAIN` order the event carries (legacy `pmlib/data.py` `load_event_tags`).

    As in legacy, only events starting on or after SAMPLE_START with an end date are tagged,
    labels are sorted by tag id, and an event without tags gets the labels [null]. Legacy's upper
    cutoff on the end date is not applied, like the one on market closing times.
    """
    labels = pl.col("tag_label")
    tag = pl.element().struct
    topic = pl.lit(None, pl.String)
    for main in TAGS_MAIN:
        topic = pl.when(labels.list.contains(main)).then(pl.lit(main)).otherwise(topic)
    start = pl.col("startDate").str.to_datetime(ISO_FORMAT, time_zone="UTC", strict=False)
    return (
        events.filter(
            (start >= pl.lit(SAMPLE_START).cast(pl.Datetime("us", "UTC")))
            & pl.col("endDate").is_not_null()
        )
        .select(
            event_id=pl.col("id").cast(pl.Int64),
            tag_label=pl.when(pl.col("tags").list.len() > 0)
            .then(
                pl.col("tags").list.eval(
                    pl.element().sort_by(tag.field("id"), tag.field("label")).struct.field("label")
                )
            )
            .otherwise(pl.concat_list(pl.lit(None, pl.String))),
        )
        .with_columns(
            *(labels.list.contains(m).cast(pl.Int64).alias(f"flag_{m}") for m in TAGS_MAIN),
            topic=topic,
        )
    )


def build_markets(markets: pl.LazyFrame, tags: pl.LazyFrame) -> pl.LazyFrame:
    """The market table from deduplicated raw markets and `event_tags`.

    Markets created before SAMPLE_START are dropped (legacy `load_markets`). Markets per event are counted
    before the binary filter and only among closed markets, as legacy counts them on all markets
    it keeps (created from SAMPLE_START and closed); null for markets without an event.
    """
    event = pl.col("events").list.first()
    closed_at = pl.col("closedTime").str.to_datetime(CLOSED_FORMAT, time_zone="UTC")
    tokens, outcomes, prices = (
        json_list("clobTokenIds"),
        json_list("outcomes"),
        json_list("outcomePrices"),
    )
    payoff = prices.cast(pl.List(pl.Float64))
    total = pl.col("payoff_first") + pl.col("payoff_second")
    return (
        markets.select(
            market_id=pl.col("id").cast(pl.Int64),
            condition_id=pl.col("conditionId"),
            question=pl.col("question"),
            slug=pl.col("slug"),
            volume=pl.col("volume").cast(pl.Float64),
            created_at=pl.col("createdAt").str.to_datetime(ISO_FORMAT, time_zone="UTC"),
            closed_at=closed_at,
            token_first=tokens.list.get(0, null_on_oob=True),
            token_second=tokens.list.get(1, null_on_oob=True),
            position_first=pl.col("positionIds").list.get(0, null_on_oob=True),
            position_second=pl.col("positionIds").list.get(1, null_on_oob=True),
            outcome_first=outcomes.list.get(0, null_on_oob=True),
            outcome_second=outcomes.list.get(1, null_on_oob=True),
            payoff_first=pl.when(closed_at.is_not_null()).then(
                payoff.list.get(0, null_on_oob=True)
            ),
            payoff_second=pl.when(closed_at.is_not_null()).then(
                payoff.list.get(1, null_on_oob=True)
            ),
            event_id=event.struct.field("id").cast(pl.Int64),
            event_title=event.struct.field("title"),
            event_volume=event.struct.field("volume"),
            n_outcomes=outcomes.list.len(),
            n_tokens=tokens.list.len(),
        )
        # Payoffs scaled to sum to 1 (#76); a null or zero sum leaves them as they are.
        .with_columns(
            pl.when(total > 0).then(pl.col(c) / total).otherwise(pl.col(c)).alias(c)
            for c in ("payoff_first", "payoff_second")
        )
        .filter(pl.col("created_at") >= pl.lit(SAMPLE_START).cast(pl.Datetime("us", "UTC")))
        .with_columns(
            num_markets_per_event=pl.when(pl.col("event_id").is_not_null())
            .then(
                pl.col("condition_id")
                .filter(pl.col("closed_at").is_not_null())
                .drop_nulls()
                .n_unique()
                .over("event_id")
            )
            .cast(pl.Int64)
        )
        .filter((pl.col("n_outcomes") == 2) & (pl.col("n_tokens") == 2))
        .drop("n_outcomes", "n_tokens")
        .join(tags, on="event_id", how="left")
        .with_columns(pl.col("topic").fill_null("Others"))
    )


def market_tokens(markets: pl.LazyFrame) -> pl.LazyFrame:
    """One row per token of the market table: token id, outcome label, payoff and whether it is
    the first outcome, plus the market columns (legacy `build_market_tokens`). A position id that
    differs from the outcome's `clobTokenIds` entry is one more token of that outcome."""
    per_token = ("token", "position", "outcome", "payoff")
    rest = pl.exclude([f"{c}_{side}" for c in per_token for side in ("first", "second")])
    return pl.concat(
        rows.select(
            rest,
            token_id=pl.col(f"{id_column}_{side}"),
            outcome=pl.col(f"outcome_{side}"),
            payoff=pl.col(f"payoff_{side}"),
            is_first=pl.lit(side == "first"),
        )
        for side in ("first", "second")
        for id_column, rows in (
            ("token", markets),
            ("position", markets.filter(pl.col(f"position_{side}") != pl.col(f"token_{side}"))),
        )
    )


def process_markets(paths: DataPaths) -> Path:
    """Build the market table from the raw files and write it, unless it is newer than all of
    them and than the start of a rebuild for a new code version or `--force` (`start_rebuild`);
    return its path. Every trade-table month depends on it, so an unchanged market table keeps
    them all.

    The markets and events files are read in one `collect_all`, so their gzip streams decompress
    in parallel; in a single plan the join reads one side after the other (62 s instead of 41 s
    on the 2026-10-21 download, measured on Yale with 32 cores; 25 GB peak memory).
    """
    raw = paths.raw_markets_dir
    out = paths.interim_markets_file
    since = start_rebuild(paths, "markets")
    inputs = sorted(raw.glob("markets_*.jsonl.gz")) + sorted(raw.glob("events_*.jsonl.gz"))
    if is_current(out, inputs, since):
        return out
    out.parent.mkdir(parents=True, exist_ok=True)
    t0 = fs_now(out.parent)  # dated by its start, so a raw file landing during it counts next run
    markets, events = pl.collect_all(
        [scan_raw(raw, "markets", MARKET_SCHEMA), scan_raw(raw, "events", EVENT_SCHEMA)]
    )
    tags = event_tags(latest(events.lazy()))
    tmp = out.with_suffix(".tmp")
    build_markets(latest(markets.lazy()), tags).sink_parquet(tmp)
    tmp.rename(out)
    os.utime(out, (t0, t0))
    return out
