"""Accounts, draw count and account-event tables shared by the skill-test and classification tests."""

import polars as pl

from pmskills.config import PNL_SCALE

ALICE = "0x" + "a1" * 20
BOB = "0x" + "b0" * 20
N = 1000


def table(rows: list[tuple[str, int, float]]) -> pl.LazyFrame:
    """An account-event table of (account, event id, PnL in dollars) rows, PnL as nano-dollars."""
    account, event, pnl = zip(*rows, strict=True)
    return pl.LazyFrame(
        {"account": account, "event_id": event, "pnl_nano": [round(x * PNL_SCALE) for x in pnl]},
        schema={"account": pl.String, "event_id": pl.Int64, "pnl_nano": pl.Int64},
    )
