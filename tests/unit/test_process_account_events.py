"""Tests for pmskills.process.account_events, on hand-written market and trade tables."""

from datetime import UTC, date, datetime
from pathlib import Path

import polars as pl
import pytest

from pmskills.paths import DataPaths
from pmskills.process.account_events import (
    event_resolution,
    lookup_tables,
    process_account_events,
    sample,
)

ALICE, BOB = "0xa11ce", "0xb0b"
UTC_US = pl.Datetime("us", "UTC")


def day(month: int, d: int) -> datetime:
    """Midnight UTC of a day in 2024."""
    return datetime(2024, month, d, tzinfo=UTC)


def markets(rows: list[tuple[int, int, datetime | None, float | None]]) -> pl.DataFrame:
    """A market table of (market id, event id, closing time, payoff of the first token) rows;
    market m has tokens "m1" and "m2", and the second token pays 1 minus the first."""
    ids, events, closed, payoffs = zip(*rows, strict=True)
    return pl.DataFrame(
        {
            "market_id": ids,
            "event_id": events,
            "closed_at": closed,
            "token_first": [f"{m}1" for m in ids],
            "token_second": [f"{m}2" for m in ids],
            "outcome_first": ["Yes"] * len(ids),
            "outcome_second": ["No"] * len(ids),
            "payoff_first": payoffs,
            "payoff_second": [None if p is None else 1 - p for p in payoffs],
        },
        schema_overrides={"closed_at": UTC_US, "payoff_first": pl.Float64},
    )


def trades(rows: list[tuple[str, str, int, float, float, bool, int | None]]) -> pl.DataFrame:
    """A trade table of (account, token, direction, shares, price, taker flag, event id) rows."""
    account, token, direction, shares, price, is_taker, event = zip(*rows, strict=True)
    return pl.DataFrame(
        {
            "timestamp": [day(1, 1)] * len(rows),
            "account": account,
            "counterparty": ["0xc0"] * len(rows),
            "token_id": token,
            "direction": direction,
            "shares": shares,
            "usdc": [q * p for q, p in zip(shares, price, strict=True)],
            "price": price,
            "is_taker": is_taker,
            "event_id": event,
        },
        schema_overrides={"timestamp": UTC_US, "direction": pl.Int8, "event_id": pl.Int64},
    )


@pytest.fixture
def inputs(tmp_path: Path) -> DataPaths:
    """A market table and two months of fills.

    Event 10 (market 1) resolved; event 20 has a resolved market 2 and an open market 3; event 30
    has two resolved markets, 4 and 5. Token 99 is in no market. Two event ids in the trade files
    are stale, as if the market table had been rebuilt since: a null for token 41 and 99 for 99.
    The data folder's name has a quote, which must not break the SQL.
    """
    paths = DataPaths(tmp_path / "it's data")
    paths.interim_trades_dir.mkdir(parents=True)
    markets(
        [
            (1, 10, day(2, 10), 1.0),
            (2, 20, day(2, 5), 0.0),
            (3, 20, None, None),
            (4, 30, day(3, 1), 0.0),
            (5, 30, day(3, 15), 1.0),
        ]
    ).write_parquet(paths.interim_markets_file)
    trades(
        [
            (ALICE, "11", 1, 10.0, 0.40, True, 10),
            (BOB, "21", 1, 2.0, 0.50, False, 20),
            (ALICE, "41", 1, 1.0, 0.10, False, 30),
            (ALICE, "41", 1, 1.0, 0.20, False, 30),
            (ALICE, "99", 1, 5.0, 0.50, True, 99),
        ]
    ).write_parquet(paths.interim_trades_dir / "2024-01.parquet")
    trades(
        [
            (ALICE, "11", -1, 4.0, 0.70, False, 10),
            (ALICE, "41", -1, 2.0, 0.15, False, None),
        ]
    ).write_parquet(paths.interim_trades_dir / "2024-02.parquet")
    return paths


@pytest.fixture
def table(inputs: DataPaths) -> pl.DataFrame:
    """The account-event table of the fixture's inputs."""
    return pl.read_parquet(process_account_events(inputs))


@pytest.mark.unit
def test_one_row_per_account_event(table: pl.DataFrame) -> None:
    """Fills of one account and event in different months share a row; the event comes from the
    market table, so fills of tokens in no market are dropped whatever event id the trade files
    hold; rows are sorted by account and event."""
    assert table.select("account", "event_id").rows() == [(ALICE, 10), (ALICE, 30), (BOB, 20)]


@pytest.mark.unit
def test_pnl(table: pl.DataFrame) -> None:
    """The event PnL sums direction × shares × (payoff − price) over the account's fills:
    10 × (1 − 0.40) − 4 × (1 − 0.70) = 4.8, held exactly as Int64 nano-dollars."""
    assert table.schema["pnl_nano"] == pl.Int64
    assert table["pnl_nano"][0] == 4_800_000_000


@pytest.mark.unit
def test_pnl_zero_up_to_rounding_is_zero(table: pl.DataFrame) -> None:
    """−0.1 − 0.2 + 0.3 is 5.6e-17 in floating point; the table holds exactly 0."""
    assert table["pnl_nano"][1] == 0


@pytest.mark.unit
def test_pnl_null_until_every_market_resolved(table: pl.DataFrame) -> None:
    """Bob traded only the resolved market of event 20; its other market is open, so the PnL and
    the resolution time are null while the activity columns are not."""
    bob = table.row(2, named=True)
    assert bob["pnl_nano"] is None and bob["resolved_at"] is None
    assert (bob["n_trades"], bob["volume"]) == (1, 1.0)


@pytest.mark.unit
def test_activity_columns(table: pl.DataFrame) -> None:
    """Number of fills, of taker fills and USDC volume per account and event; counts are integers
    and the volume an exact sum of micro-dollars (as floats, 0.1 + 0.2 + 0.3 is 0.6000000000000001)."""
    assert table.schema["n_trades"] == table.schema["n_taker"] == pl.Int64
    assert table["n_trades"].to_list() == [2, 3, 1]
    assert table["n_taker"].to_list() == [1, 0, 0]
    assert table["volume"].to_list() == [6.8, 0.6, 1.0]


@pytest.mark.unit
def test_resolved_at_is_last_market_closing(table: pl.DataFrame) -> None:
    """An event resolves when its last market closes, traded by the account or not."""
    assert table["resolved_at"].to_list() == [day(2, 10), day(3, 15), None]


@pytest.mark.unit
def test_sample_ending_at_a_month_end(inputs: DataPaths) -> None:
    """Up to 2024-02-29, event 20 resolves on market 2 alone, as its open market 3 is out of the
    sample: Bob's PnL is 2 × (0 − 0.50) = −1. Event 30 closes in March and is left out. The cut
    goes to its own file; the full table is not written."""
    out = process_account_events(inputs, date(2024, 2, 29))
    assert out == inputs.account_events_file(date(2024, 2, 29))
    assert not inputs.interim_account_events_file.exists()
    cut = pl.read_parquet(out)
    assert cut.select("account", "event_id", "pnl_nano", "resolved_at").rows() == [
        (ALICE, 10, 4_800_000_000, day(2, 10)),
        (BOB, 20, -1_000_000_000, day(2, 5)),
    ]


@pytest.mark.unit
def test_fill_of_no_shares_adds_zero(inputs: DataPaths) -> None:
    """A fill of no shares has no price and adds 0 to its resolved event's PnL, not a null."""
    trades([(BOB, "11", 1, 0.0, 0.5, False, 10)]).with_columns(
        price=pl.lit(None, pl.Float64)
    ).write_parquet(inputs.interim_trades_dir / "2024-03.parquet")
    table = pl.read_parquet(process_account_events(inputs))
    bob = table.filter(account=BOB, event_id=10)
    assert bob.select("pnl_nano", "n_trades").rows() == [(0, 1)]


@pytest.mark.unit
def test_sample_without_trade_files_is_an_error(inputs: DataPaths) -> None:
    """A sample ending before the first month of fills stops with a clear error."""
    with pytest.raises(FileNotFoundError, match="no trade table files up to 2023-12-31"):
        process_account_events(inputs, date(2023, 12, 31))


@pytest.mark.unit
def test_sample_keeps_the_trade_files_up_to_its_month() -> None:
    """Only the monthly trade files up to the month of `last` enter the sample."""
    files = [Path(f"{m}.parquet") for m in ("2025-11", "2025-12", "2026-01")]
    _, kept = sample(pl.LazyFrame(), files, date(2025, 12, 31))
    assert kept == files[:2]


@pytest.mark.unit
def test_event_resolution() -> None:
    """An event without a payoff in some market is open, even if that market has closed."""
    m = markets(
        [
            (1, 10, day(1, 5), 1.0),
            (2, 10, day(1, 9), 0.5),
            (3, 20, day(1, 5), 1.0),
            (4, 20, None, None),
            (5, 30, day(1, 5), None),
        ]
    )
    out = event_resolution(m.lazy()).collect().sort("event_id")
    assert out.rows() == [(10, day(1, 9)), (20, None), (30, None)]


@pytest.mark.unit
def test_lookup_tables() -> None:
    """One row per token of a market in an event, with its payoff, and one per event; a token id
    in two markets is an error."""
    m = markets([(1, 10, day(1, 5), 1.0), (2, 20, None, None)])
    tokens, events = lookup_tables(m.lazy())
    assert tokens.sort("token_id").rows() == [
        ("11", 1, 10, 1.0),
        ("12", 1, 10, 0.0),
        ("21", 2, 20, None),
        ("22", 2, 20, None),
    ]
    assert events.sort("event_id").rows() == [(10, day(1, 5)), (20, None)]
    with pytest.raises(AssertionError, match="several markets"):
        lookup_tables(pl.concat([m, m.head(1).with_columns(market_id=pl.lit(3, pl.Int64))]).lazy())
