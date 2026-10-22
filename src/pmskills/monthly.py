"""The monthly classification files: data/processed/classification_YYYY-MM-DD.parquet.

Each file runs the skill test and the classification on the account-events whose event resolved by
its month-end; events still open then are left out, as are accounts with no resolved event.

The draws depend only on (account, event, draw), so an account's random PnLs at a month-end are its
random PnLs at the previous month-end plus those of its events resolved in between. The test is
therefore run once: the draws of each event are summed per account and resolution month, and running
totals over the months give each account's test at every month in which it has a newly resolved
event. A file holds every account's latest such row, which is unchanged until the account's next
one. The result is the same as testing each month-end from scratch, at the cost of testing it once.
"""

import logging
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import polars as pl

from pmskills.classify import classify
from pmskills.config import SAMPLE_START, TRADES_LAST_DAY
from pmskills.paths import DataPaths
from pmskills.skill import draw_sums, pvalues

log = logging.getLogger(__name__)

COLUMNS: tuple[str, ...] = ("account_id", "n", "n_events", "taker_share", "pnl", "p", "class")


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


def account_months(account_events: pl.LazyFrame, last: date) -> pl.LazyFrame:
    """One row per account and month-end, up to `last`, in whose month the account has a resolved
    event: the columns of the classification file on all its events resolved by that month-end,
    `month` and `next_month`, the account's next such month-end (null if none).

    `n`, `n_events`, `taker_share` and `pnl` cover the same account-events as the test. Rows are
    sorted by account and month.
    """
    cutoff = datetime.combine(last + timedelta(days=1), time(), UTC)
    resolved = account_events.filter(pl.col("resolved_at") < cutoff).with_columns(
        month=pl.col("resolved_at").dt.date().dt.month_end()
    )
    keys = ["account", "month"]
    activity = resolved.group_by(keys).agg(
        n=pl.col("n_trades").sum(), n_taker=pl.col("n_taker").sum()
    )
    running = (
        draw_sums(resolved, keys)
        .join(activity, on=keys, validate="1:1")
        .sort(keys)
        .with_columns(pl.exclude(keys).cum_sum().over("account"))
    )
    return (
        classify(pvalues(running))
        .with_columns(
            account_id=pl.col("account").str.to_lowercase(),
            next_month=pl.col("month").shift(-1).over("account"),
            taker_share=pl.col("n_taker") / pl.col("n"),
        )
        .select("account_id", "month", "next_month", *COLUMNS[1:])
    )


def classification(months: pl.DataFrame, end: date) -> pl.DataFrame:
    """The classification file of month-end `end` from `account_months` output: each account's
    latest row by `end`."""
    month, next_month = pl.col("month"), pl.col("next_month")
    latest = (month <= end) & (next_month.is_null() | (next_month > end))
    return months.filter(latest).select(COLUMNS)


def write_classifications(paths: DataPaths, last: date | None = None) -> list[Path]:
    """Write the classification file of every month-end from the sample start to `last` and return
    their paths. `last` defaults to the last month of trades that is complete, the month before
    TRADES_LAST_DAY's.

    Accounts are tested in 16 chunks by the first hex digit of the address, which bounds the memory
    of the random PnLs (1,000 Int64 per account and month). Each file is written next to its final
    path and renamed, so a killed run leaves no partial file.
    """
    last = last or TRADES_LAST_DAY.replace(day=1) - timedelta(days=1)
    account_events = pl.scan_parquet(paths.interim_account_events_file)
    account = pl.col("account")
    splits = [f"0x{digit}" for digit in "123456789abcdef"]
    chunks = []
    for lo, hi in zip([None, *splits], [*splits, None], strict=True):
        in_chunk = pl.lit(True)
        if lo is not None:
            in_chunk &= account >= lo
        if hi is not None:
            in_chunk &= account < hi
        chunks.append(account_months(account_events.filter(in_chunk), last).collect())
        log.info("accounts from %s: %d account-months", lo or "0x0", chunks[-1].height)
    months = pl.concat(chunks).sort("account_id", "month")
    paths.processed_dir.mkdir(parents=True, exist_ok=True)
    files = []
    for end in month_ends(SAMPLE_START, last):
        out = paths.classification_file(end)
        tmp = out.with_suffix(".tmp")
        table = classification(months, end)
        table.write_parquet(tmp)
        tmp.rename(out)
        log.info("%s: %d accounts", out.name, table.height)
        files.append(out)
    return files
