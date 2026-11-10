"""Checks of the trade table, interim/trades/YYYY-MM.parquet.

- trades.reconcile: the fills add up from raw to the table. The converted exchange V1 units hold
  every raw V1 log, and the converted V2 units every raw V2 log but the parlay fills (#40), by the
  log's key (block number, log index), so a fill dropped and another repeated in conversion fails;
  the month file holds as many rows as the converted units, those of no market included.
- trades.rows: no key field is null; directions are ±1; shares, USDC and prices are in range (a
  taker order's record can be above 1: 23 of 2.1B fills to 2026-11, whose USDC is what the account
  got, so their PnL is right; more than TAKER_ABOVE_ONE_MAX in a month fails);
  timestamps are in the month; addresses are well-formed.
- trades.unmatched: at most UNMATCHED_MAX_SHARE of all fills are of no market, so a market download
  that lost markets fails. No cap applies per month: early months have up to 58% (2023-01, a small
  month), as the market universe is the Gamma markets file.
- trades.unmatched_rise, per month: the month's share of fills of no market is at most
  UNMATCHED_MAX_RISE above its last passing or accepted result, so a market table that lost the
  markets of one month fails even when the whole table stays under its cap.
"""

from datetime import UTC, date, datetime, time
from pathlib import Path

import duckdb
import polars as pl

from pmskills.config import TAKER_ABOVE_ONE_MAX, UNMATCHED_MAX_RISE, UNMATCHED_MAX_SHARE
from pmskills.contracts import EXCHANGE_V3, PARLAY_MODULE
from pmskills.download.logs import next_month
from pmskills.paths import DataPaths, sql_path
from pmskills.process.trades import month_inputs
from pmskills.validate.core import Outcome, baseline
from pmskills.validate.raw import parquet_rows

ADDRESS = r"^0x[0-9a-f]{40}$"
REQUIRED = ["timestamp", "account", "counterparty", "token_id", "direction", "shares", "usdc",
            "is_taker", "fee"]  # fmt: skip


def month_file(paths: DataPaths, month: str) -> Path:
    """The trade table file of a month."""
    return paths.interim_trades_dir / f"{month}.parquet"


def raw_units(paths: DataPaths, month: str) -> tuple[list[Path], list[Path]]:
    """The raw exchange V1 and V2 unit files of a month."""
    v1_dir, _, v2_dir = month_inputs(paths).get(month, (None, None, None))
    v1 = sorted(v1_dir.glob("*.parquet")) if v1_dir else []
    v2 = sorted(v2_dir.glob("*.parquet")) if v2_dir else []
    return v1, v2


def reconcile_scopes(paths: DataPaths) -> dict[str, list[Path]]:
    """Every month with raw fills or a trade table file, with its raw and converted units and its
    month file."""
    months = set(month_inputs(paths)) | {f.stem for f in paths.interim_trades_dir.glob("*.parquet")}
    scopes = {}
    for month in sorted(months):
        v1, v2 = raw_units(paths, month)
        converted = [paths.unit_file(f) for f in v1 + v2]
        scopes[month] = [
            *v1,
            *v2,
            *[f for f in [*converted, month_file(paths, month)] if f.exists()],
        ]
    return scopes


def file_scopes(paths: DataPaths) -> dict[str, list[Path]]:
    """Every trade table file, by month."""
    return {f.stem: [f] for f in sorted(paths.interim_trades_dir.glob("*.parquet"))}


def all_scope(paths: DataPaths) -> dict[str, list[Path]]:
    """The whole trade table, as one scope."""
    return {"all": sorted(paths.interim_trades_dir.glob("*.parquet"))}


def rows_of(files: list[Path]) -> int:
    """The rows of the Parquet files `files`, from their footers (0 for none)."""
    return pl.scan_parquet(files).select(pl.len()).collect().item() if files else 0


# A raw exchange V2 log that is a parlay fill: an ExchangeV3 log whose token id (data word 1)
# starts with the parlay module.
PARLAY = f"address = '{EXCHANGE_V3}' and substr(data, 67, 2) = '{PARLAY_MODULE}'"


def parlay_logs(files: list[Path]) -> int:
    """The raw exchange V2 logs in `files` that are parlay fills."""
    if not files:
        return 0
    with duckdb.connect() as con:
        row = con.execute(
            f"select count(*) from read_parquet([{', '.join(map(sql_path, files))}]) where {PARLAY}"
        ).fetchone()
    assert row is not None
    return row[0]


def key_differences(raw: list[Path], converted: list[Path], keep: str = "true") -> tuple[int, int]:
    """The logs of the raw units `raw` that SQL `keep` selects and the converted units
    `converted` lack, and the converted fills that are not such a log, by (block number, log
    index); a repeat counts as one more."""
    if not raw:
        return 0, rows_of(converted)
    with duckdb.connect() as con:
        row = con.execute(f"""
            with r as (
                select blockNumber::bigint as b, logIndex::bigint as i
                from read_parquet([{", ".join(map(sql_path, raw))}]) where {keep}
            ), c as (
                select block_number::bigint as b, log_index::bigint as i
                from read_parquet([{", ".join(map(sql_path, converted))}])
            )
            select (select count(*) from (select * from r except all select * from c)),
                   (select count(*) from (select * from c except all select * from r))
        """).fetchone()
    assert row is not None
    return row[0], row[1]


def check_reconcile(paths: DataPaths, scope: str) -> Outcome:
    """trades.reconcile on one month."""
    v1, v2 = raw_units(paths, scope)
    out = month_file(paths, scope)
    missing = [f for f in [*map(paths.unit_file, v1 + v2), out] if not f.exists()]
    if not v1 + v2:
        return Outcome(False, "a trade table file with no raw fills", examples=[out.name])
    if missing:
        names = [str(f.relative_to(paths.base_dir)) for f in missing]
        return Outcome(
            False, f"{len(missing)} files not built: run pmskills process", examples=names
        )
    raw_v1, raw_v2 = rows_of(v1), rows_of(v2)
    parlays = parlay_logs(v2)
    conv_v1 = rows_of([paths.unit_file(f) for f in v1])
    conv_v2 = rows_of([paths.unit_file(f) for f in v2])
    table = parquet_rows(out)
    lost_v1, extra_v1 = key_differences(v1, [paths.unit_file(f) for f in v1])
    lost_v2, extra_v2 = key_differences(v2, [paths.unit_file(f) for f in v2], f"not ({PARLAY})")
    observed = {"raw_v1": raw_v1, "raw_v2": raw_v2, "parlays": parlays, "converted_v1": conv_v1,
                "converted_v2": conv_v2, "trade_rows": table, "lost_v1": lost_v1,
                "extra_v1": extra_v1, "lost_v2": lost_v2, "extra_v2": extra_v2}  # fmt: skip
    problems = []
    for name, lost, extra in (("V1", lost_v1, extra_v1), ("V2", lost_v2, extra_v2)):
        if lost or extra:
            problems.append(
                f"exchange {name}: {lost:,} raw fills not converted, {extra:,} converted fills "
                "not in the raw logs (by block and log index)"
            )
    if table != conv_v1 + conv_v2:
        problems.append(f"{conv_v1 + conv_v2:,} converted fills, {table:,} trade table rows")
    if problems:
        return Outcome(False, problems[0], observed, problems)
    return Outcome(
        True, f"{raw_v1 + raw_v2:,} raw logs less {parlays:,} parlays = {table:,} rows", observed
    )


def row_problems(month: str) -> dict[str, pl.Expr]:
    """For each rule of trades.rows, the expression of the rows of `month` that break it."""
    start = datetime.combine(date.fromisoformat(f"{month}-01"), time(), UTC)
    end = datetime.combine(next_month(start.date()), time(), UTC)
    ts = pl.col("timestamp").dt.convert_time_zone("UTC")
    return {
        "null_key": pl.any_horizontal(pl.col(REQUIRED).is_null()),
        "bad_direction": ~pl.col("direction").is_in([1, -1]),
        "negative_amount": (pl.col("shares") < 0) | (pl.col("usdc") < 0),
        "price_out_of_range": (pl.col("price") < 0) | ((pl.col("price") > 1) & ~pl.col("is_taker")),
        "taker_price_above_1": (pl.col("price") > 1) & pl.col("is_taker"),
        "outside_month": (ts < pl.lit(start)) | (ts >= pl.lit(end)),
        "bad_address": ~pl.col("account").str.contains(ADDRESS)
        | ~pl.col("counterparty").str.contains(ADDRESS),
        "non_finite": ~pl.all_horizontal(pl.col("shares", "usdc", "fee").is_finite()),
    }


def check_rows(paths: DataPaths, scope: str) -> Outcome:
    """trades.rows on one month file."""
    rules = row_problems(scope)
    lf = pl.scan_parquet(month_file(paths, scope))
    counts = (
        lf.select(rows=pl.len(), **{k: e.fill_null(False).sum() for k, e in rules.items()})
        .collect()
        .row(0, named=True)
    )
    allowed = {"rows": counts["rows"], "taker_price_above_1": TAKER_ABOVE_ONE_MAX}
    bad = {k: v for k, v in counts.items() if v > allowed.get(k, 0)}
    if not bad:
        return Outcome(True, f"{counts['rows']:,} fills, every field in range", counts)
    first = next(iter(bad))
    sample = lf.filter(rules[first].fill_null(False)).head(3).collect()
    examples = [f"{k}: {v:,} fills" for k, v in bad.items()] + [
        f"{first}: {row}" for row in sample.iter_rows(named=True)
    ]
    return Outcome(
        False, f"{sum(bad.values()):,} rule breaks in {counts['rows']:,} fills", counts, examples
    )


def unmatched_by_month(files: list[Path]) -> pl.DataFrame:
    """Per trade table file: its month, fills, fills of no market and their share, largest share
    first."""
    return (
        pl.scan_parquet(files, include_file_paths="file")
        .group_by("file")
        .agg(rows=pl.len(), unmatched=pl.col("market_id").is_null().sum())
        .collect()
        .select(
            month=pl.col("file").str.extract(r"(\d{4}-\d{2})\.parquet$"),
            rows="rows",
            unmatched="unmatched",
            share=pl.col("unmatched") / pl.col("rows"),
        )
        .sort("share", descending=True)
    )


def check_unmatched(paths: DataPaths, scope: str) -> Outcome:
    """trades.unmatched on the whole trade table; the months with the largest shares are the
    examples."""
    months = unmatched_by_month(all_scope(paths)["all"])
    rows, unmatched = int(months["rows"].sum()), int(months["unmatched"].sum())
    share = unmatched / max(rows, 1)
    examples = [
        f"{r['month']}: {r['unmatched']:,} of {r['rows']:,} fills ({r['share']:.4%})"
        for r in months.head(3).iter_rows(named=True)
    ]
    detail = (
        f"{unmatched:,} of {rows:,} fills ({share:.4%}) match no market, "
        f"limit {UNMATCHED_MAX_SHARE:.2%}"
    )
    observed = {"rows": rows, "unmatched": unmatched, "share": share}
    return Outcome(share <= UNMATCHED_MAX_SHARE, detail, observed, examples)


def check_unmatched_rise(paths: DataPaths, scope: str) -> Outcome:
    """trades.unmatched_rise on one month file."""
    row = unmatched_by_month([month_file(paths, scope)]).row(0, named=True)
    observed = {k: row[k] for k in ("rows", "unmatched", "share")}
    now = f"{row['unmatched']:,} of {row['rows']:,} fills ({row['share']:.4%}) match no market"
    base = baseline(paths, "trades.unmatched_rise", scope)
    if base is None:
        return Outcome(True, f"{now}; no earlier result to compare with", observed)
    rise = row["share"] - base["share"]
    detail = f"{now}, {base['share']:.4%} before ({rise:+.4%}, limit +{UNMATCHED_MAX_RISE:.2%})"
    return Outcome(rise <= UNMATCHED_MAX_RISE, detail, observed)
