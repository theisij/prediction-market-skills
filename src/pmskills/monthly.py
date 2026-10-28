"""The monthly classification files: data/processed/classification_YYYY-MM-DD.parquet.

Each file runs the skill test and the classification on the account-event rows resolved by its
month-end: each event on its markets resolved by then, as in the paper's sample (#32). Markets still
open are left out, as are accounts with no resolved market.

The draws depend only on (account, event, draw), so an account's random PnLs at a month-end are its
random PnLs at the previous month-end plus those of its rows resolved in between. The test is
therefore run once, with the resolution month as the period of `skill_test`: one pass gives each
account's test at every month in which it has a newly resolved event. A file holds every account's
latest such row, which is unchanged until the account's next one. The result is the same as testing
each month-end from scratch (the whole history in 1/30 of the time).
"""

import logging
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import polars as pl

from pmskills import ui
from pmskills.classify import classify
from pmskills.config import PNL_SCALE, SAMPLE_START
from pmskills.paths import DataPaths
from pmskills.skill import skill_test

log = logging.getLogger(__name__)

COLUMNS: tuple[str, ...] = (
    "account_id",
    "n",
    "n_events",
    "taker_share",
    "pnl",
    "fees",
    "p",
    "class",
)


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


def account_months(account_events: pl.LazyFrame, last: date) -> pl.DataFrame:
    """One row per account and month-end, up to `last`, in whose month the account has a resolved
    event: the columns of the classification file on all its events resolved by that month-end,
    `month` and `next_month`, the account's next such month-end (null if none).

    `n`, `n_events`, `taker_share`, `pnl` and `fees` cover the same account-events as the test. Rows are
    sorted by account and month.
    """
    cutoff = datetime.combine(last + timedelta(days=1), time(), UTC)
    resolved = account_events.filter(pl.col("resolved_at") < cutoff).with_columns(
        month=pl.col("resolved_at").dt.date().dt.month_end()
    )
    keys = ["account", "month"]
    activity = (
        resolved.group_by(keys)
        .agg(
            n=pl.col("n_trades").sum(),
            n_taker=pl.col("n_taker").sum(),
            fee_nano=pl.col("fee_nano").sum(),
        )
        .sort(keys)
        .with_columns(pl.col("n", "n_taker", "fee_nano").cum_sum().over("account"))
    )
    tests = classify(skill_test(resolved, period="month").lazy())
    return (
        tests.join(activity, on=keys, validate="1:1", maintain_order="left")
        .with_columns(
            account_id=pl.col("account").str.to_lowercase(),
            next_month=pl.col("month").shift(-1).over("account"),
            taker_share=pl.col("n_taker") / pl.col("n"),
            fees=pl.col("fee_nano") / PNL_SCALE,
        )
        .select("account_id", "month", "next_month", *COLUMNS[1:])
        .collect()
    )


def classification(months: pl.DataFrame, end: date) -> pl.DataFrame:
    """The classification file of month-end `end` from `account_months` output: each account's
    latest row by `end`."""
    month, next_month = pl.col("month"), pl.col("next_month")
    latest = (month <= end) & (next_month.is_null() | (next_month > end))
    return months.filter(latest).select(COLUMNS)


def last_complete_month(paths: DataPaths) -> date:
    """The month-end before the latest month of the trade table, whose fills may still be coming
    in. A month that has just ended therefore waits until the next month's first fills are in
    (the first 1000-block unit, ~30 min)."""
    months = [f.stem for f in paths.interim_trades_dir.glob("*.parquet")]
    if not months:
        raise ValueError("no trade table: run pmskills process trades first")
    latest = max(months)
    return date.fromisoformat(f"{latest}-01") - timedelta(days=1)


def write_classifications(paths: DataPaths, last: date | None = None) -> list[Path]:
    """Write the classification file of every month-end from the sample start to `last` and return
    their paths. `last` defaults to `last_complete_month`.

    Each file is written next to its final path and renamed, so a killed run leaves no partial file.
    """
    last = last or last_complete_month(paths)
    months = account_months(pl.scan_parquet(paths.interim_account_events_file), last)
    log.info("%d account-months", months.height)
    paths.processed_dir.mkdir(parents=True, exist_ok=True)
    files = []
    ends = month_ends(SAMPLE_START, last)
    with ui.progress(len(ends), "month-ends") as advance:
        for end in ends:
            out = paths.classification_file(end)
            tmp = out.with_suffix(".tmp")
            table = classification(months, end)
            table.write_parquet(tmp)
            tmp.rename(out)
            log.info("%s: %d accounts", out.name, table.height)
            files.append(out)
            advance(info=f"{end}")
    return files
