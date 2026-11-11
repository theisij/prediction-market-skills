"""Tests of the trade table checks: fills reconciled from raw to the table, row rules, unmatched."""

from pathlib import Path

import polars as pl
import pytest

from pmskills.contracts import EXCHANGE_V3
from pmskills.paths import DataPaths
from pmskills.process.trades import process_trades
from pmskills.validate import CHECKS, trades
from pmskills.validate.core import run_checks
from tests.unit.test_process_trades import (
    ALICE,
    BOB,
    CTF_V1,
    market_table,
    no_refunds,
    v1_log,
    v2_log,
    write_unit,
)

JAN, MAY = 1706659200, 1714600000  # 2024-01-31 and 2024-05-01 (UTC)


@pytest.fixture
def paths(tmp_path: Path) -> DataPaths:
    """A data folder built by `process trades`: 2024-01 with two exchange V1 fills of market 1 and
    one of unknown token 99; 2024-05 with an exchange V2 fill and a parlay fill."""
    paths = market_table(tmp_path)
    write_unit(paths.raw_trades_v1_dir / "2024-01", 1, 2, [
        v1_log(JAN, ALICE, CTF_V1, 0, 11, 4_000_000, 10_000_000),
        v1_log(JAN, BOB, ALICE, 11, 0, 10_000_000, 4_000_000),
        v1_log(JAN + 1, ALICE, BOB, 0, 99, 1_000_000, 2_000_000),
    ])  # fmt: skip
    parlay = (3 << 248) + 5
    write_unit(paths.raw_trades_v2_dir / "2024-05", 1, 2, [
        v2_log(MAY, ALICE, BOB, 0, 11, 4_000_000, 10_000_000, 0),
        v2_log(MAY, ALICE, BOB, 0, parlay, 1_000_000, 2_000_000, 1, contract=EXCHANGE_V3),
    ])  # fmt: skip
    no_refunds(paths, "2024-01")
    process_trades(paths)
    return paths


@pytest.mark.unit
def test_fills_reconcile_from_raw_to_the_table(paths: DataPaths) -> None:
    """Raw logs less parlays equal the table's rows; a table row too many and a missing converted
    unit fail."""
    assert trades.check_reconcile(paths, "2024-01").ok
    may = trades.check_reconcile(paths, "2024-05")
    assert may.ok and may.observed["parlays"] == 1 and may.observed["trade_rows"] == 1
    f = trades.month_file(paths, "2024-01")
    df = pl.read_parquet(f)
    pl.concat([df, df.head(1)]).write_parquet(f)
    assert (
        "3 converted fills, 4 trade table rows" in trades.check_reconcile(paths, "2024-01").detail
    )
    next(paths.interim_trades_v2_dir.glob("*/*.parquet")).unlink()
    assert "1 files not built" in trades.check_reconcile(paths, "2024-05").detail


@pytest.mark.unit
def test_rows_follow_the_rules(paths: DataPaths) -> None:
    """A built month passes; a fill of another month, a bad direction and a price above 1 are each
    counted, the price on maker fills only (a taker order's record can be above 1)."""
    assert trades.check_rows(paths, "2024-01").ok
    f = trades.month_file(paths, "2024-01")
    df = pl.read_parquet(f)
    bad = df.with_columns(
        timestamp=pl.when(pl.int_range(pl.len()) == 0)
        .then(pl.col("timestamp").dt.offset_by("1d"))
        .otherwise("timestamp"),
        price=pl.lit(1.5),
        direction=pl.when(pl.int_range(pl.len()) == 2).then(0).otherwise("direction").cast(pl.Int8),
    )
    bad.write_parquet(f)
    out = trades.check_rows(paths, "2024-01")
    assert not out.ok
    makers = int((~df["is_taker"]).sum())
    assert 0 < makers < len(df)
    assert (out.observed["outside_month"], out.observed["price_out_of_range"]) == (1, makers)
    assert out.observed["bad_direction"] == 1


@pytest.mark.unit
@pytest.mark.parametrize(
    ("rule", "column", "row", "value"),
    [
        ("null_key", "fee", 0, None),
        ("negative_amount", "shares", 1, -1.0),
        ("bad_address", "counterparty", 2, "0x12"),
        ("non_finite", "usdc", 1, float("inf")),
    ],
)
def test_each_row_rule_counts_its_row(
    paths: DataPaths, rule: str, column: str, row: int, value: object
) -> None:
    """One fill broken in one field fails the month, counted under its rule."""
    f = trades.month_file(paths, "2024-01")
    df = pl.read_parquet(f)
    col = pl.when(pl.int_range(pl.len()) == row).then(pl.lit(value, df.schema[column]))
    df.with_columns(col.otherwise(pl.col(column)).alias(column)).write_parquet(f)
    out = trades.check_rows(paths, "2024-01")
    assert not out.ok and out.observed[rule] == 1


@pytest.mark.unit
def test_unmatched_share_is_limited(paths: DataPaths, monkeypatch: pytest.MonkeyPatch) -> None:
    """One fill of the table's four matches no market: over the limit, under a limit of one half;
    its month comes first in the examples."""
    out = trades.check_unmatched(paths, "all")
    assert not out.ok and (out.observed["unmatched"], out.observed["rows"]) == (1, 4)
    assert out.examples[0].startswith("2024-01: 1 of 3 fills")
    monkeypatch.setattr(trades, "UNMATCHED_MAX_SHARE", 0.5)
    assert trades.check_unmatched(paths, "all").ok


@pytest.mark.unit
def test_a_month_whose_unmatched_share_rises_fails(paths: DataPaths) -> None:
    """With no earlier run a month passes; once a run has passed, a month that loses its market
    fails, as a market table that lost one month's markets would."""
    rise = [c for c in CHECKS if c.id == "trades.unmatched_rise"]
    assert "no earlier result" in trades.check_unmatched_rise(paths, "2024-01").detail
    run_checks(paths, rise)
    f = trades.month_file(paths, "2024-01")
    pl.read_parquet(f).with_columns(market_id=pl.lit(None, pl.Int64)).write_parquet(f)
    out = trades.check_unmatched_rise(paths, "2024-01")
    assert not out.ok and "33.3333% before" in out.detail


@pytest.mark.unit
def test_scopes_list_every_input(paths: DataPaths) -> None:
    """A month's reconcile scope reads its raw units, their converted files and its month file;
    the row checks read the month file, the unmatched check the whole table."""
    raw_v1 = next(paths.raw_trades_v1_dir.glob("2024-01/*.parquet"))
    month = trades.reconcile_scopes(paths)["2024-01"]
    assert month == [raw_v1, paths.unit_file(raw_v1), trades.month_file(paths, "2024-01")]
    assert trades.file_scopes(paths)["2024-05"] == [trades.month_file(paths, "2024-05")]
    assert len(trades.all_scope(paths)["all"]) == 2


@pytest.mark.unit
def test_taker_records_above_1_are_bounded(
    paths: DataPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A few taker records priced above 1 pass; more than TAKER_ABOVE_ONE_MAX in a month fail, as
    a decoding error on taker records would."""
    f = trades.month_file(paths, "2024-01")
    pl.read_parquet(f).with_columns(price=pl.lit(1.5)).filter("is_taker").write_parquet(f)
    out = trades.check_rows(paths, "2024-01")
    assert out.ok and out.observed["taker_price_above_1"] >= 1
    monkeypatch.setattr(trades, "TAKER_ABOVE_ONE_MAX", 0)
    assert not trades.check_rows(paths, "2024-01").ok


@pytest.mark.unit
def test_a_fill_swapped_in_conversion_fails(paths: DataPaths) -> None:
    """A converted unit with one fill repeated in place of another has the raw unit's row count
    but not its keys (block number, log index), and fails."""
    f = next(paths.interim_trades_v1_dir.glob("*/*.parquet"))
    df = pl.read_parquet(f)
    pl.concat([df.tail(1), df.tail(df.height - 1)]).write_parquet(f)
    out = trades.check_reconcile(paths, "2024-01")
    assert not out.ok and out.observed["converted_v1"] == out.observed["raw_v1"] == 3
    assert (out.observed["lost_v1"], out.observed["extra_v1"]) == (1, 1)
    assert trades.reconcile_counts([], []) == dict.fromkeys(
        ["raw", "skipped", "converted", "lost", "extra"], 0
    )
