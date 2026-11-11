"""Tests of the classification file checks: the files, the row rules, monotone months, drift."""

from datetime import date
from pathlib import Path

import polars as pl
import pytest

from pmskills.classify import classify
from pmskills.paths import DataPaths
from pmskills.skill import pvalue
from pmskills.validate import outputs

GOOD = {
    "account_id": ["0x" + "a" * 40, "0x" + "b" * 40, "0x" + "c" * 40],
    "n": [30, 12, 2],
    "n_events": [12, 10, 1],
    "taker_share": [0.5, 1.0, 0.0],
    "pnl": [100.0, -5.0, 0.0],
    "fees": [1.0, 0.0, -0.5],
    "p": [0.01, 0.97, 0.25],
    "class": ["skilled", "anti-skilled", "unlucky"],
}


def write(paths: DataPaths, end: date, rows: dict) -> Path:
    """A classification file of month-end `end` with `rows`, in the published types."""
    paths.processed_dir.mkdir(parents=True, exist_ok=True)
    f = paths.classification_file(end)
    pl.DataFrame(rows, schema=outputs.SCHEMA).write_parquet(f)
    return f


@pytest.mark.unit
def test_one_file_per_complete_month_end(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """With trades to March, January and February have files; a missing file, a file for March and
    a column of another type fail."""
    monkeypatch.setattr(outputs, "SAMPLE_START", date(2024, 1, 1))
    paths = DataPaths(tmp_path)
    paths.interim_trades_dir.mkdir(parents=True)
    for m in ("2024-01", "2024-02", "2024-03"):
        (paths.interim_trades_dir / f"{m}.parquet").touch()
    write(paths, date(2024, 1, 31), GOOD)
    f = write(paths, date(2024, 2, 29), GOOD)
    assert outputs.check_files(paths, "all").ok
    f.unlink()
    write(paths, date(2024, 3, 31), GOOD)
    pl.DataFrame(GOOD).write_parquet(paths.classification_file(date(2024, 1, 31)))
    examples = outputs.check_files(paths, "all").examples
    assert "no file for 2024-02-29" in examples
    assert "a file for 2024-03-31, which is not a complete month-end" in examples
    assert any(e.startswith("classification_2024-01-31.parquet: columns") for e in examples)


@pytest.mark.unit
def test_rows_follow_the_rules(tmp_path: Path) -> None:
    """Good rows pass; a repeated account, a wrong class, a p outside its clip bounds and a taker
    share above 1 are each counted."""
    paths = DataPaths(tmp_path)
    write(paths, date(2024, 1, 31), GOOD)
    assert outputs.check_rows(paths, "2024-01-31").ok
    bad = {k: [*v, v[0]] for k, v in GOOD.items()}
    bad["class"][1] = "lucky"
    bad["p"][2] = 0.2  # one event: p is at least 1/4
    bad["taker_share"][0] = 1.5
    write(paths, date(2024, 1, 31), bad)
    out = outputs.check_rows(paths, "2024-01-31")
    assert not out.ok
    counts = {k: out.observed[k] for k in ("duplicate_account", "wrong_class", "p_out_of_bounds",
                                           "taker_share_out_of_range")}  # fmt: skip
    assert counts == {"duplicate_account": 2, "wrong_class": 1, "p_out_of_bounds": 1,
                      "taker_share_out_of_range": 1}  # fmt: skip


@pytest.mark.unit
@pytest.mark.parametrize(
    ("rule", "column", "row", "value"),
    [
        ("null", "fees", 1, None),
        ("bad_account_id", "account_id", 1, "0x12"),
        ("bad_counts", "n", 0, 11),  # fewer fills than its 12 events
        ("non_finite", "fees", 0, float("inf")),
    ],
)
def test_each_row_rule_counts_its_row(
    tmp_path: Path, rule: str, column: str, row: int, value: object
) -> None:
    """One row broken in one field fails the file, counted under its rule."""
    paths = DataPaths(tmp_path)
    bad = {k: list(v) for k, v in GOOD.items()}
    bad[column][row] = value
    write(paths, date(2024, 1, 31), bad)
    out = outputs.check_rows(paths, "2024-01-31")
    assert not out.ok and out.observed[rule] == 1


@pytest.mark.unit
def test_class_rule_agrees_with_classify() -> None:
    """The check's rule from the float p gives the class `classify` gives from the integer counts,
    at the cutoffs too (gt + eq / 2 of 50 and 950 in 1,000 draws) and below ten events."""
    gt = [0, 49, 50, 50, 900, 950, 950, 951, 999, 10, 960]
    eq = [0, 1, 0, 1, 0, 0, 1, 0, 1, 0, 0]
    tests = pl.DataFrame({
        "account": [str(i) for i in range(len(gt))], "gt": gt, "eq": eq,
        "n_draws": [1000] * len(gt), "n_events": [10] * 9 + [9, 9],
        "pnl": [1.0, -1.0, 0.0, 2.0, -2.0, 3.0, -3.0, 0.0, 4.0, 1.0, -1.0],
    }).with_columns(p=pvalue())  # fmt: skip
    got = classify(tests.lazy()).collect()
    assert (
        got["class"].cast(pl.String).to_list()
        == got.select(outputs.class_rule()).to_series().to_list()
    )


@pytest.mark.unit
def test_accounts_stay_from_month_to_month(tmp_path: Path) -> None:
    """Every account of a file is in the next with no fewer events or fills; one that disappears
    and one with fewer events fail."""
    paths = DataPaths(tmp_path)
    write(paths, date(2024, 1, 31), GOOD)
    more = {**GOOD, "n_events": [13, 10, 1], "n": [31, 12, 2]}
    write(paths, date(2024, 2, 29), more)
    assert outputs.check_monotone(paths, "2024-01-31..2024-02-29").ok
    fewer = {k: v[:2] for k, v in GOOD.items()} | {"n_events": [11, 10], "n": [30, 12]}
    write(paths, date(2024, 2, 29), fewer)
    out = outputs.check_monotone(paths, "2024-01-31..2024-02-29")
    assert (out.observed["missing_next"], out.observed["fewer_next"]) == (1, 1)


@pytest.mark.unit
def test_class_shares_do_not_jump(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A move of a third of the accounts between classes fails; a file too small is not compared."""
    paths = DataPaths(tmp_path)
    write(paths, date(2024, 1, 31), GOOD)
    flipped = {**GOOD, "class": ["skilled", "anti-skilled", "lucky"], "pnl": [100.0, -5.0, 1.0]}
    write(paths, date(2024, 2, 29), flipped)
    assert "not compared" in outputs.check_drift(paths, "2024-01-31..2024-02-29").detail
    monkeypatch.setattr(outputs, "DRIFT_MIN_ACCOUNTS", 3)
    out = outputs.check_drift(paths, "2024-01-31..2024-02-29")
    assert not out.ok and "+33.33 pp" in out.detail
    write(paths, date(2024, 2, 29), GOOD)
    assert outputs.check_drift(paths, "2024-01-31..2024-02-29").ok


@pytest.mark.unit
def test_output_scopes(tmp_path: Path) -> None:
    """Each file is a scope, each pair of consecutive files another, and the file check reads the
    files and the trade table's listing."""
    paths = DataPaths(tmp_path)
    paths.interim_trades_dir.mkdir(parents=True)
    (paths.interim_trades_dir / "2024-03.parquet").touch()
    jan, feb = write(paths, date(2024, 1, 31), GOOD), write(paths, date(2024, 2, 29), GOOD)
    assert outputs.file_scopes(paths) == {"2024-01-31": [jan], "2024-02-29": [feb]}
    assert outputs.pair_scopes(paths) == {"2024-01-31..2024-02-29": [jan, feb]}
    assert outputs.all_scope(paths)["all"] == [
        jan,
        feb,
        paths.interim_trades_dir / "2024-03.parquet",
    ]
