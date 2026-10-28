"""Tests for pmskills.monthly, on a hand-written account-event table."""

from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import polars as pl
import pytest

from pmskills.classify import classify
from pmskills.config import PNL_SCALE
from pmskills.monthly import (
    account_months,
    classification,
    last_complete_month,
    month_end,
    month_ends,
    write_classifications,
)
from pmskills.paths import DataPaths
from pmskills.skill import skill_test
from tests.unit.accounts import ALICE, BOB

JAN = date(2023, 1, 31)
FEB = date(2023, 2, 28)


def account_events(
    rows: list[tuple[str, int, float, int, int, datetime | None]],
) -> pl.LazyFrame:
    """An account-event table of (account, event id, PnL in dollars, trades, taker trades,
    resolution time) rows; each trade paid a 0.01 fee."""
    account, event, pnl, n_trades, n_taker, resolved_at = zip(*rows, strict=True)
    pnl_nano = [
        None if t is None else round(x * PNL_SCALE) for x, t in zip(pnl, resolved_at, strict=True)
    ]
    return pl.LazyFrame(
        {
            "account": account,
            "event_id": event,
            "pnl_nano": pnl_nano,
            "n_trades": n_trades,
            "n_taker": n_taker,
            "fee_nano": [n * PNL_SCALE // 100 for n in n_trades],
            "resolved_at": resolved_at,
        },
        schema={
            "account": pl.String,
            "event_id": pl.Int64,
            "pnl_nano": pl.Int64,
            "n_trades": pl.Int64,
            "n_taker": pl.Int64,
            "fee_nano": pl.Int64,
            "resolved_at": pl.Datetime("us", "UTC"),
        },
    )


ROWS = [
    (ALICE, 1, 2.0, 3, 1, datetime(2023, 1, 10, tzinfo=UTC)),
    (ALICE, 2, -0.5, 1, 1, datetime(2023, 1, 31, 23, 59, tzinfo=UTC)),
    (ALICE, 3, 4.0, 4, 0, datetime(2023, 2, 15, tzinfo=UTC)),
    (ALICE, 4, 9.0, 2, 2, None),
    (BOB, 5, -1.0, 2, 0, datetime(2023, 2, 1, tzinfo=UTC)),
]


def file(table: pl.LazyFrame, end: date) -> pl.DataFrame:
    """The classification file of month-end `end` of `table`."""
    return classification(account_months(table, end), end)


def rows(end: date, table: pl.LazyFrame | None = None) -> dict[str, dict]:
    """The classification of month-end `end` of `table` (default ROWS), by account."""
    out = file(account_events(ROWS) if table is None else table, end)
    return {r["account_id"]: r for r in out.iter_rows(named=True)}


@pytest.mark.unit
def test_event_enters_the_file_of_its_resolution_month() -> None:
    """Event 3 resolves on 2023-02-15: out of the January file, in the February file. Event 2,
    resolved at 23:59 on January 31, is in January; event 4 is open and in neither. Fees cumulate
    over the same events."""
    jan, feb = rows(JAN)[ALICE], rows(FEB)[ALICE]
    assert (jan["n_events"], jan["n"], jan["pnl"], jan["fees"]) == (2, 4, 1.5, 0.04)
    assert (feb["n_events"], feb["n"], feb["pnl"], feb["fees"]) == (3, 8, 5.5, 0.08)


@pytest.mark.unit
def test_accounts_without_resolved_events_are_left_out() -> None:
    """Bob's only event resolves on February 1, so he enters the February file only."""
    assert set(rows(JAN)) == {ALICE}
    assert set(rows(FEB)) == {ALICE, BOB}


@pytest.mark.unit
def test_columns() -> None:
    """The README columns; the taker share is taker trades over trades of the resolved events,
    and the account id is lowercased."""
    upper = "0x" + "A1" * 20
    table = account_events([(upper, *row[1:]) for row in ROWS if row[0] == ALICE])
    out = file(table, FEB)
    assert out.columns == [
        "account_id", "n", "n_events", "taker_share", "pnl", "fees", "p", "class"
    ]  # fmt: skip
    assert out["account_id"].to_list() == [ALICE]
    assert out["taker_share"].to_list() == [2 / 8]
    assert out["class"].to_list() == ["lucky"]


@pytest.mark.unit
def test_event_resolving_over_two_months() -> None:
    """An event whose markets resolve in January and February enters January's file with the PnL of
    its January markets and February's with the whole PnL, counted as one event."""
    table = account_events(
        [
            (ALICE, 1, 2.0, 3, 1, datetime(2023, 1, 10, tzinfo=UTC)),
            (ALICE, 1, -0.5, 1, 0, datetime(2023, 2, 3, tzinfo=UTC)),
        ]
    )
    jan, feb = rows(JAN, table)[ALICE], rows(FEB, table)[ALICE]
    assert (jan["n_events"], jan["pnl"], jan["n"]) == (1, 2.0, 3)
    assert (feb["n_events"], feb["pnl"], feb["n"]) == (1, 1.5, 4)


@pytest.mark.unit
def test_row_does_not_depend_on_other_accounts() -> None:
    """An account's row is the same with and without other accounts in the table, which lets a
    later incremental update reuse rows of the previous file."""
    alone = account_events([row for row in ROWS if row[0] == ALICE])
    assert rows(FEB, alone)[ALICE] == rows(FEB)[ALICE]


@pytest.mark.unit
def test_files_equal_the_test_from_scratch() -> None:
    """Each month-end's file equals the skill test and classification run on the account-events
    resolved by that month-end, also in February, when no event resolves and the rows carry over,
    and for events with markets resolved in both January and March."""
    resolution = [datetime(2023, m, 1 + 9 * k, tzinfo=UTC) for m in (1, 3) for k in range(3)]
    events = [
        (account, e, ((7 * e + i) % 11 - 4.5) / 3, 1, 0, resolution[(e + i) % len(resolution)])
        for i, account in enumerate((ALICE, BOB))
        for e in range(40)
    ]
    # Every third event has a second row, in the other month (resolution 0-2 are in January).
    events += [
        (account, e, 0.5, 1, 0, resolution[(e + i + 3) % len(resolution)])
        for i, account in enumerate((ALICE, BOB))
        for e in range(0, 40, 3)
    ]
    table = account_events(events)
    months = account_months(table, date(2023, 3, 31))
    for end in month_ends(JAN, date(2023, 3, 31)):
        cutoff = datetime.combine(end + timedelta(days=1), time(), UTC)
        scratch = classify(skill_test(table.filter(pl.col("resolved_at") < cutoff)).lazy())
        columns = ["n_events", "pnl", "p", "class"]
        assert classification(months, end).select(columns).equals(scratch.select(columns).collect())


@pytest.mark.unit
@pytest.mark.parametrize(
    ("day", "expected"),
    [(date(2023, 1, 1), JAN), (date(2024, 2, 10), date(2024, 2, 29)), (FEB, FEB)],
)
def test_month_end(day: date, expected: date) -> None:
    """The last day of the month, leap years included."""
    assert month_end(day) == expected


@pytest.mark.unit
def test_month_ends() -> None:
    """Every month-end from the first month up to the last date, across a year."""
    ends = month_ends(date(2023, 11, 5), date(2024, 3, 30))
    assert ends == [date(2023, 11, 30), date(2023, 12, 31), date(2024, 1, 31), date(2024, 2, 29)]


@pytest.mark.unit
def test_write_classifications(tmp_path: Path) -> None:
    """One file per month-end from the sample start, each the classification of its date."""
    paths = DataPaths(tmp_path)
    paths.interim_dir.mkdir()
    account_events(ROWS).collect().write_parquet(paths.interim_account_events_file)
    files = write_classifications(paths, last=FEB)
    assert [f.name for f in sorted(paths.processed_dir.iterdir())] == [
        "classification_2023-01-31.parquet",
        "classification_2023-02-28.parquet",
    ]
    assert files == [paths.classification_file(JAN), paths.classification_file(FEB)]
    expected = file(account_events(ROWS), FEB)
    assert pl.read_parquet(files[1]).equals(expected)


@pytest.mark.unit
def test_last_complete_month(tmp_path: Path) -> None:
    """The default last month-end is the one before the latest month of the trade table."""
    paths = DataPaths(tmp_path)
    paths.interim_trades_dir.mkdir(parents=True)
    for month in ("2026-03", "2026-04", "2026-10"):
        (paths.interim_trades_dir / f"{month}.parquet").touch()
    assert last_complete_month(paths) == date(2026, 9, 30)


@pytest.mark.unit
def test_last_complete_month_needs_a_trade_table(tmp_path: Path) -> None:
    """Without a trade table there is no last month-end to default to."""
    with pytest.raises(ValueError, match="no trade table"):
        last_complete_month(DataPaths(tmp_path))
