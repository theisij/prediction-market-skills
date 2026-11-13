"""Checks of the market table, interim/markets.parquet.

- markets.payoffs (a warning): the number of resolved markets that pay other than 1/0, 0/1 or
  0.5/0.5 may not rise over its newest accepted run, or its first passing run. The market table
  scales Gamma's payoffs to sum to 1 (#76); the markets left, at 0/0 or in between (such as
  0.9998/0.0002), are probably closed but not resolved on chain (254 on 2026-11-13). Every run
  lists them, the largest by volume first.
"""

from pathlib import Path

import polars as pl

from pmskills.paths import DataPaths
from pmskills.validate.core import MAX_EXAMPLES, Outcome, baseline

PAYOFFS = [(1.0, 0.0), (0.0, 1.0), (0.5, 0.5)]


def all_scope(paths: DataPaths) -> dict[str, list[Path]]:
    """The market table, as one scope; none before it is built."""
    f = paths.interim_markets_file
    return {"all": [f]} if f.exists() else {}


def check_payoffs(paths: DataPaths, scope: str) -> Outcome:
    """markets.payoffs on the market table; the largest odd markets by volume are the examples."""
    first, second = pl.col("payoff_first"), pl.col("payoff_second")
    resolved = (
        pl.scan_parquet(paths.interim_markets_file)
        .select("market_id", "closed_at", "volume", first, second)
        .filter(first.is_not_null() & second.is_not_null())
        .collect()
    )
    usual = pl.any_horizontal((first == a) & (second == b) for a, b in PAYOFFS)
    odd = resolved.filter(~usual).sort(
        "volume", "market_id", descending=[True, False], nulls_last=True
    )
    zero = odd.filter((first == 0) & (second == 0)).height
    examples = [
        f"market {r['market_id']} (closed {r['closed_at']:%Y-%m-%d}, ${r['volume'] or 0:,.0f}): "
        f"{r['payoff_first']:g}/{r['payoff_second']:g}"
        for r in odd.head(MAX_EXAMPLES).iter_rows(named=True)
    ]
    now = (
        f"{odd.height:,} of {resolved.height:,} resolved markets pay other than 1/0, 0/1 or "
        f"0.5/0.5: {zero:,} pay 0/0, {odd.height - zero:,} in between"
    )
    observed = {"resolved": resolved.height, "odd": odd.height, "zero": zero}
    base = baseline(paths, "markets.payoffs", scope)
    if base is None:
        return Outcome(True, f"{now}; no earlier result to compare with", observed, examples)
    return Outcome(odd.height <= base["odd"], f"{now}; {base['odd']:,} before", observed, examples)
