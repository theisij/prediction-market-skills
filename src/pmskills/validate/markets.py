"""Checks of the market table, interim/markets.parquet.

- markets.payoffs (a warning): every resolved market pays 1/0, 0/1 or 0.5/0.5. The market table
  scales Gamma's payoffs to sum to 1 (#76); the markets left, at 0/0 or in between (such as
  0.9998/0.0002), are probably closed but not resolved on chain. They are listed, the largest by
  volume first, without failing the run.
"""

from pathlib import Path

import polars as pl

from pmskills.paths import DataPaths
from pmskills.validate.core import MAX_EXAMPLES, Outcome

PAYOFFS = [(1.0, 0.0), (0.0, 1.0), (0.5, 0.5)]


def all_scope(paths: DataPaths) -> dict[str, list[Path]]:
    """The market table, as one scope."""
    return {"all": [paths.interim_markets_file]}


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
    odd = resolved.filter(~usual).sort("volume", descending=True, nulls_last=True)
    zero = odd.filter((first == 0) & (second == 0)).height
    examples = [
        f"market {r['market_id']} (closed {r['closed_at']:%Y-%m-%d}, ${r['volume'] or 0:,.0f}): "
        f"{r['payoff_first']:g}/{r['payoff_second']:g}"
        for r in odd.head(MAX_EXAMPLES).iter_rows(named=True)
    ]
    detail = (
        f"{odd.height:,} of {resolved.height:,} resolved markets pay other than 1/0, 0/1 or "
        f"0.5/0.5: {zero:,} pay 0/0, {odd.height - zero:,} in between"
    )
    observed = {"resolved": resolved.height, "odd": odd.height, "zero": zero}
    return Outcome(odd.is_empty(), detail, observed, examples)
