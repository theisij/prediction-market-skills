"""Tests for pmskills.process.markets, on hand-written Gamma records."""

import gzip
import json
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from pmskills.config import BUILD_VERSIONS
from pmskills.paths import DataPaths, start_rebuild
from pmskills.process import markets

OLD, NEW = "20261001T000000Z", "20261021T000000Z"


def write(path: Path, records: list[dict[str, Any]]) -> None:
    """Write records as a gzipped JSON lines file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r) + "\n")


def market(id_: int, event: int | None = 10, **fields: Any) -> dict[str, Any]:
    """A resolved binary market of `event`, created in 2024; `fields` override."""
    return {
        "id": str(id_),
        "conditionId": f"0xc{id_}",
        "question": f"Q{id_}?",
        "slug": f"q{id_}",
        "volume": "100.5",
        "createdAt": "2024-01-02T03:04:05.123Z",
        "closedTime": "2024-02-01 00:00:00+00",
        "updatedAt": "2026-10-01T00:00:00.5Z",
        "clobTokenIds": json.dumps([f"{id_}1", f"{id_}2"]),
        "outcomes": '["Yes", "No"]',
        "outcomePrices": '["1", "0"]',
        "events": [] if event is None else [{"id": str(event), "title": "E", "volume": 7}],
        "description": "ignored",
        **fields,
    }


def event(
    id_: int,
    *labels: str,
    updated: str = "2026-10-01T00:00:00Z",
    start: str = "2024-01-01T00:00:00Z",
) -> dict[str, Any]:
    """An event with tags, their ids in reverse order of the labels."""
    tags = [{"label": t, "id": str(len(labels) - i)} for i, t in enumerate(labels)]
    return {
        "id": str(id_),
        "updatedAt": updated,
        "startDate": start,
        "endDate": "2024-03-01T00:00:00Z",
        "tags": tags,
    }


@pytest.fixture
def table(tmp_path: Path) -> pl.DataFrame:
    """The market table built from two download runs."""
    raw = DataPaths(tmp_path).raw_markets_dir
    write(
        raw / f"markets_{OLD}.jsonl.gz",
        [
            market(1, question="old"),  # refreshed in NEW
            market(2, closedTime="2024-02-01 00:00:00.25+00", outcomePrices='["0.5", "0.5"]'),
            market(3, outcomes='["A", "B", "C"]', clobTokenIds='["31", "32", "33"]'),
            market(4, clobTokenIds=None),
            market(5, createdAt="2022-12-31T23:59:59Z"),
            market(6, event=None),
            market(7, event=20, closedTime=None, outcomePrices='["0.6", "0.4"]'),
            market(8, event=30, positionIds=["801", "802"]),
            market(9, event=40, positionIds=["91", "92"]),
            market(10, outcomes="[Yes, No]"),
            market(11, event=50, clobTokenIds=' ["111", "112"] ', outcomes='["A\\u00e9", "B"]'),
            market(12, outcomes='["A\\x", "B"]'),  # not a JSON escape: dropped, not a crash
            market(13, event=None, outcomePrices='["1", "1"]'),  # a 50-50 market as Gamma has it
            market(14, event=None, outcomePrices='["0", "0"]'),
            market(15, event=None, outcomePrices='["0.3", "0.3"]'),
            market(16, event=None, outcomePrices='["2", "0"]'),
            market(17, event=None, outcomePrices='["1"]'),  # no second payoff
        ],
    )
    write(raw / f"markets_{NEW}.jsonl.gz", [market(1, updatedAt="2026-10-21T00:00:00Z")])
    write(
        raw / f"events_{OLD}.jsonl.gz",
        [
            event(10, "Crypto"),
            event(20, "Sports", "Politics"),
            event(30, "Sports", start="2022-12-31T00:00:00Z"),
            event(40),
        ],
    )
    write(
        raw / f"events_{NEW}.jsonl.gz",
        [event(10, "Politics", "Tech", "Crypto", updated="2026-10-21T00:00:00Z")],
    )
    out = markets.process_markets(DataPaths(tmp_path))
    assert out == DataPaths(tmp_path).interim_markets_file
    return pl.read_parquet(out).sort("market_id")


@pytest.mark.unit
def test_keeps_binary_markets_since_sample_start(table: pl.DataFrame) -> None:
    """Non-binary, token-less, malformed and pre-2023 markets are dropped; the rest kept once."""
    assert table["market_id"].to_list() == [1, 2, 6, 7, 8, 9, 11, 13, 14, 15, 16, 17]


@pytest.mark.unit
def test_latest_download_wins(table: pl.DataFrame) -> None:
    """A market refreshed in a later run takes the later record."""
    assert table.filter(market_id=1)["question"].item() == "Q1?"


@pytest.mark.unit
def test_tokens_payoffs_and_times(table: pl.DataFrame) -> None:
    """First token and its payoff as given; open markets have null payoffs and closing time."""
    row = table.filter(market_id=2).row(0, named=True)
    assert (row["token_first"], row["token_second"]) == ("21", "22")
    assert (row["outcome_first"], row["outcome_second"]) == ("Yes", "No")
    assert (row["payoff_first"], row["payoff_second"]) == (0.5, 0.5)
    assert row["created_at"] == datetime(2024, 1, 2, 3, 4, 5, 123000, tzinfo=UTC)
    assert row["closed_at"] == datetime(2024, 2, 1, 0, 0, 0, 250000, tzinfo=UTC)
    assert row["volume"] == 100.5
    open_ = table.filter(market_id=7).row(0, named=True)
    assert open_["closed_at"] is None
    assert (open_["payoff_first"], open_["payoff_second"]) == (None, None)


@pytest.mark.unit
def test_payoffs_scale_to_sum_to_one(table: pl.DataFrame) -> None:
    """Payoffs are scaled to sum to 1, as the chain pays (#76): 1/1 and 0.3/0.3 pay 0.5 each and
    2/0 pays 1/0; 1/0 and 0.5/0.5 are unchanged, 0/0 stays 0/0, and a market with a payoff
    missing keeps the other as it is."""
    columns = "market_id", "payoff_first", "payoff_second"
    payoffs = {r[0]: r[1:] for r in table.select(columns).rows()}
    assert payoffs[13] == (0.5, 0.5)
    assert payoffs[14] == (0.0, 0.0)
    assert payoffs[15] == (0.5, 0.5)
    assert payoffs[16] == (1.0, 0.0)
    assert payoffs[17] == (1.0, None)
    assert payoffs[1] == (1.0, 0.0)
    assert payoffs[2] == (0.5, 0.5)
    assert payoffs[7] == (None, None)


@pytest.mark.unit
def test_event_fields_and_topic(table: pl.DataFrame) -> None:
    """Event fields from the first event; topic is the last main tag in TAGS_MAIN order."""
    rows = {r["market_id"]: r for r in table.iter_rows(named=True)}
    assert rows[1]["event_id"] == 10
    assert rows[1]["event_volume"] == 7.0
    # Counted before the binary filter: markets 1 to 4, 10 and 12 of event 10 (5 is pre-2023).
    assert rows[1]["num_markets_per_event"] == 6
    assert rows[1]["tag_label"] == ["Crypto", "Tech", "Politics"]  # by tag id
    assert rows[1]["topic"] == "Tech"
    assert (rows[1]["flag_Politics"], rows[1]["flag_Sports"]) == (1, 0)
    assert rows[7]["topic"] == "Politics"
    assert rows[6]["event_id"] is None
    assert rows[6]["num_markets_per_event"] is None
    assert rows[7]["num_markets_per_event"] == 0  # open markets are not counted
    assert rows[6]["topic"] == "Others"
    # Events starting before SAMPLE_START are not tagged; events without tags get [null].
    assert (rows[8]["topic"], rows[8]["flag_Sports"], rows[8]["tag_label"]) == (
        "Others",
        None,
        None,
    )
    assert (rows[9]["topic"], rows[9]["flag_Sports"], rows[9]["tag_label"]) == ("Others", 0, [None])


@pytest.mark.unit
def test_market_tokens_one_row_per_token(table: pl.DataFrame) -> None:
    """Each market gives a first and a second token with their own payoff."""
    tokens = markets.market_tokens(table.lazy()).collect().filter(market_id=1).sort("token_id")
    assert tokens.select("token_id", "outcome", "payoff", "is_first").rows() == [
        ("11", "Yes", 1.0, True),
        ("12", "No", 0.0, False),
    ]


@pytest.mark.unit
def test_position_ids_are_more_tokens_of_the_outcome(table: pl.DataFrame) -> None:
    """A position id that differs from the clob id adds a row with the same outcome and payoff, in
    the same order; an equal or missing one adds none."""
    tokens = markets.market_tokens(table.lazy()).collect().sort("token_id")
    columns = "token_id", "outcome", "payoff", "is_first"
    assert tokens.filter(market_id=8).select(columns).rows() == [
        ("801", "Yes", 1.0, True),
        ("802", "No", 0.0, False),
        ("81", "Yes", 1.0, True),
        ("82", "No", 0.0, False),
    ]
    assert tokens.filter(market_id=9)["token_id"].to_list() == ["91", "92"]  # equal
    assert tokens.filter(market_id=6)["token_id"].to_list() == ["61", "62"]  # missing
    assert tokens["token_id"].is_unique().all()
    assert "position_first" not in tokens.columns


@pytest.mark.unit
def test_market_table_is_rebuilt_only_after_a_new_download(
    table: pl.DataFrame, tmp_path: Path
) -> None:
    """A market table newer than its raw files is kept; a newer raw file rebuilds it."""
    paths = DataPaths(tmp_path)
    out = paths.interim_markets_file
    for raw in paths.raw_markets_dir.glob("*.jsonl.gz"):
        os.utime(raw, (1e9, 1e9))
    os.utime(out, (1e9, 1e9))
    markets.process_markets(paths)
    assert out.stat().st_mtime == 1e9
    os.utime(raw, (1e9 + 1, 1e9 + 1))
    markets.process_markets(paths)
    assert out.stat().st_mtime > 1e9 + 1


@pytest.mark.unit
def test_market_table_is_dated_by_the_start_of_its_build(
    table: pl.DataFrame, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The table carries the time its build started, so a raw file written during the build is
    newer than it and rebuilds it next run, as for the trade-table months."""
    paths = DataPaths(tmp_path)
    for raw in paths.raw_markets_dir.glob("*.jsonl.gz"):
        os.utime(raw, (1e9, 1e9))
    os.utime(paths.interim_markets_file, (1e9 - 1, 1e9 - 1))  # older than its inputs
    monkeypatch.setattr(markets, "fs_now", lambda folder: 1e9 + 5)
    assert markets.process_markets(paths).stat().st_mtime == 1e9 + 5


@pytest.mark.unit
def test_current_table_is_kept_unless_forced_or_outdated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A table newer than its raw files is kept; `force` or a new code version rebuilds it once."""
    paths = DataPaths(tmp_path)
    write(paths.raw_markets_dir / f"markets_{OLD}.jsonl.gz", [market(1)])
    write(paths.raw_markets_dir / f"events_{OLD}.jsonl.gz", [event(10)])
    out = markets.process_markets(paths)

    def rebuilt(force: bool = False) -> bool:
        """Whether a run writes the table again."""
        before = out.stat().st_mtime_ns
        if force:
            start_rebuild(paths, "markets", force=True)
        return markets.process_markets(paths).stat().st_mtime_ns != before

    assert not rebuilt()
    assert rebuilt(force=True)
    assert not rebuilt()
    monkeypatch.setitem(BUILD_VERSIONS, "markets", 2)
    assert rebuilt()
    assert not rebuilt()
