"""The monthly classification files: data/processed/classification_YYYY-MM-DD.parquet.

Each file runs the skill test and the classification on the account-events whose event resolved by
its month-end; events still open then are left out, as are accounts with no resolved event. The
draws depend only on (account, event, draw), so an account's row depends only on its own resolved
account-events: an incremental update can recompute just the accounts with events resolved since
the previous file and copy the other rows, with the same output.
"""

import logging
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import polars as pl

from pmskills.classify import classify
from pmskills.config import SAMPLE_START, TRADES_LAST_DAY
from pmskills.paths import DataPaths
from pmskills.skill import skill_test

log = logging.getLogger(__name__)


def month_end(day: date) -> date:
    """The last day of the month of `day`."""
    return (day.replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1)


def month_ends(first: date, last: date) -> list[date]:
    """The month-ends from the month of `first` up to `last`."""
    ends = []
    end = month_end(first)
    while end <= last:
        ends.append(end)
        end = month_end(end + timedelta(days=1))
    return ends


def classification(account_events: pl.LazyFrame, end: date) -> pl.LazyFrame:
    """The classification file of month-end `end`: one row per account with an event resolved by
    `end` (before 00:00 UTC of the next day), with the columns of the README table.

    `n`, `n_events`, `taker_share` and `pnl` cover the same account-events as the test.
    """
    cutoff = datetime.combine(end + timedelta(days=1), time(), UTC)
    resolved = account_events.filter(pl.col("resolved_at") < cutoff)
    activity = resolved.group_by("account").agg(
        n=pl.col("n_trades").sum(),
        taker_share=pl.col("n_taker").sum() / pl.col("n_trades").sum(),
    )
    return (
        classify(skill_test(resolved))
        .join(activity, on="account", validate="1:1")
        .select(
            pl.col("account").str.to_lowercase().alias("account_id"),
            "n",
            "n_events",
            "taker_share",
            "pnl",
            "p",
            "class",
        )
        .sort("account_id")
    )


def write_classifications(paths: DataPaths, last: date | None = None) -> list[Path]:
    """Write the classification file of every month-end from the sample start to `last` and return
    their paths. `last` defaults to the last month of trades that is complete, the month before
    TRADES_LAST_DAY's.

    Each file is written next to its final path and renamed, so a killed run leaves no partial file.
    """
    last = last or TRADES_LAST_DAY.replace(day=1) - timedelta(days=1)
    account_events = pl.scan_parquet(paths.interim_account_events_file)
    paths.processed_dir.mkdir(parents=True, exist_ok=True)
    files = []
    for end in month_ends(SAMPLE_START, last):
        out = paths.classification_file(end)
        tmp = out.with_suffix(".tmp")
        table = classification(account_events, end).collect()
        table.write_parquet(tmp)
        tmp.rename(out)
        log.info("%s: %d accounts", out.name, table.height)
        files.append(out)
    return files
