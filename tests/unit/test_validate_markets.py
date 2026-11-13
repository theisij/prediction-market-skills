"""Tests of the market table checks: the number of resolved markets that pay other than 1/0, 0/1
or 0.5/0.5 does not rise."""

from datetime import UTC, datetime
from pathlib import Path

import polars as pl
import pytest

from pmskills.paths import DataPaths
from pmskills.validate import CHECKS, markets
from pmskills.validate.core import run_checks

CLOSED = datetime(2024, 7, 1, tzinfo=UTC)
Row = tuple[int, float, float | None, float | None]
PAYOFFS = [c for c in CHECKS if c.id == "markets.payoffs"]


def write_markets(paths: DataPaths, *rows: Row) -> None:
    """A market table of (market id, volume, first payoff, second payoff) rows, closed on CLOSED,
    or open (no closing time) where both payoffs are null."""
    paths.interim_markets_file.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        [(i, None if f is None and s is None else CLOSED, v, f, s) for i, v, f, s in rows],
        schema={
            "market_id": pl.Int64,
            "closed_at": pl.Datetime("us", "UTC"),
            "volume": pl.Float64,
            "payoff_first": pl.Float64,
            "payoff_second": pl.Float64,
        },
        orient="row",
    ).write_parquet(paths.interim_markets_file)


@pytest.mark.unit
def test_odd_payoffs_are_counted_and_listed_largest_first(tmp_path: Path) -> None:
    """0/0 and in-between payoffs are counted apart and listed by volume, then market id; 1/0,
    0/1 and 0.5/0.5 are usual and open markets are not counted. With no earlier run it passes."""
    paths = DataPaths(tmp_path)
    write_markets(
        paths,
        (1, 10.0, 1, 0), (2, 10.0, 0, 1), (3, 10.0, 0.5, 0.5), (4, 10.0, None, None),
        (6, 5.0, 0, 0), (5, 5.0, 0, 0), (7, 900.0, 0.9998, 0.0002),
    )  # fmt: skip
    out = markets.check_payoffs(paths, "all")
    assert out.ok and "no earlier result" in out.detail
    assert out.observed == {"resolved": 6, "odd": 3, "zero": 2}
    assert "2 pay 0/0, 1 in between" in out.detail
    assert out.examples == [
        "market 7 (closed 2024-07-01, $900): 0.9998/0.0002",
        "market 5 (closed 2024-07-01, $5): 0/0",
        "market 6 (closed 2024-07-01, $5): 0/0",
    ]


@pytest.mark.unit
def test_a_rise_in_odd_markets_warns(tmp_path: Path) -> None:
    """Once a run has passed, as many odd markets pass and one more warns, without failing the
    run."""
    paths = DataPaths(tmp_path)
    write_markets(paths, (1, 10.0, 1, 0), (2, 5.0, 0, 0))
    run_checks(paths, PAYOFFS)
    assert markets.check_payoffs(paths, "all").ok
    write_markets(paths, (1, 10.0, 1, 0), (2, 5.0, 0, 0), (3, 5.0, 0.9, 0.1))
    out = markets.check_payoffs(paths, "all")
    assert not out.ok and out.detail.endswith("; 1 before")
    report, _ = run_checks(paths, PAYOFFS)
    assert report["status"] == "PASS" and report["counts"]["FAIL"] == 1


@pytest.mark.unit
def test_no_scope_before_the_market_table_is_built(tmp_path: Path) -> None:
    """Without a market table there is nothing to check, rather than a missing file."""
    paths = DataPaths(tmp_path)
    assert markets.all_scope(paths) == {}
    write_markets(paths, (1, 10.0, 1, 0))
    assert markets.all_scope(paths) == {"all": [paths.interim_markets_file]}
