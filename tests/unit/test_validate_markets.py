"""Tests of the market table checks: resolved markets pay 1/0, 0/1 or 0.5/0.5."""

from datetime import UTC, datetime
from pathlib import Path

import polars as pl
import pytest

from pmskills.paths import DataPaths
from pmskills.validate import CHECKS, markets

CLOSED = datetime(2024, 7, 1, tzinfo=UTC)


def write_markets(tmp_path: Path, *rows: tuple[int, float, float | None, float | None]) -> DataPaths:
    """A market table of (market id, volume, first payoff, second payoff) rows, closed on CLOSED,
    or open (no closing time) where both payoffs are null."""
    paths = DataPaths(tmp_path)
    ids, volumes, first, second = zip(*rows, strict=True)
    paths.interim_markets_file.parent.mkdir(parents=True)
    pl.DataFrame(
        {
            "market_id": ids,
            "closed_at": [None if f is None and s is None else CLOSED for f, s in zip(first, second)],
            "volume": volumes,
            "payoff_first": first,
            "payoff_second": second,
        },
        schema_overrides={"closed_at": pl.Datetime("us", "UTC"), "payoff_first": pl.Float64,
                          "payoff_second": pl.Float64},  # fmt: skip
    ).write_parquet(paths.interim_markets_file)
    return paths


@pytest.mark.unit
def test_usual_payoffs_pass(tmp_path: Path) -> None:
    """1/0, 0/1 and 0.5/0.5 pass; open markets are not counted."""
    paths = write_markets(tmp_path, (1, 10.0, 1, 0), (2, 10.0, 0, 1), (3, 10.0, 0.5, 0.5),
                          (4, 10.0, None, None))  # fmt: skip
    out = markets.check_payoffs(paths, "all")
    assert out.ok and out.observed == {"resolved": 3, "odd": 0, "zero": 0}


@pytest.mark.unit
def test_odd_payoffs_warn_largest_first(tmp_path: Path) -> None:
    """0/0 and in-between payoffs are counted apart and listed by volume; the check only warns."""
    paths = write_markets(tmp_path, (1, 10.0, 1, 0), (2, 5.0, 0, 0), (3, 900.0, 0.9998, 0.0002))
    out = markets.check_payoffs(paths, "all")
    assert not out.ok and out.observed == {"resolved": 3, "odd": 2, "zero": 1}
    assert out.examples == [
        "market 3 (closed 2024-07-01, $900): 0.9998/0.0002",
        "market 2 (closed 2024-07-01, $5): 0/0",
    ]
    assert "1 pay 0/0, 1 in between" in out.detail
    assert next(c for c in CHECKS if c.id == "markets.payoffs").severity == "warn"
