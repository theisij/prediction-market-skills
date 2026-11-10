"""Tests of the check runner: statuses, the gate, accepted failures, kept passes and the report."""

import json
import os
from pathlib import Path

import pytest

from pmskills.paths import DataPaths
from pmskills.validate.core import Check, Outcome, run_checks


def checks(inputs: list[Path], calls: list[str]) -> list[Check]:
    """A passing check on `inputs`, a failing error check, a failing warning and a check that
    raises; each run is appended to `calls`."""

    def run(name: str, ok: bool):  # noqa: ANN202 - a test double
        def f(paths: DataPaths, scope: str) -> Outcome:
            calls.append(name)
            return Outcome(ok, f"{name} {scope}", {"n": 1}, ["example"] if not ok else [])

        return f

    def boom(paths: DataPaths, scope: str) -> Outcome:
        calls.append("boom")
        raise RuntimeError("disk on fire")

    return [
        Check("t.pass", "error", lambda p: {"all": inputs}, run("pass", True)),
        Check("t.fail", "error", lambda p: {"a": [], "b": []}, run("fail", False)),
        Check("t.warn", "warn", lambda p: {"all": []}, run("warn", False)),
        Check("t.boom", "error", lambda p: {"all": []}, boom),
    ]


@pytest.mark.unit
def test_statuses_gate_and_report(tmp_path: Path) -> None:
    """Failures of error checks fail the run, warnings do not, a check that raises fails, and the
    report holds every result and the SHA-256 of the classification files."""
    paths = DataPaths(tmp_path)
    paths.processed_dir.mkdir(parents=True)
    (paths.processed_dir / "classification_2024-01-31.parquet").write_bytes(b"x")
    report, results = run_checks(paths, checks([], []))
    assert report["status"] == "FAIL"
    assert report["counts"] == {"PASS": 1, "FAIL": 4}
    by_check = {(r.check, r.scope): r for r in results}
    assert by_check[("t.boom", "all")].status == "FAIL"
    assert "disk on fire" in by_check[("t.boom", "all")].detail
    assert not by_check[("t.warn", "all")].blocking
    saved = json.loads((paths.validation_dir / "latest.json").read_text())
    assert saved == json.loads((paths.validation_dir / f"{report['run_id']}.json").read_text())
    assert saved["outputs"] == {
        "classification_2024-01-31.parquet":
            "2d711642b726b04401627ca9fbac32f5c8530fb1903cc4db02258717921a4881"
    }  # fmt: skip


@pytest.mark.unit
def test_accepted_failures_do_not_block(tmp_path: Path) -> None:
    """Accepting the failing checks by id passes the run and marks their results; an unknown id is
    an error."""
    paths = DataPaths(tmp_path)
    report, results = run_checks(paths, checks([], []), accept=["t.fail", "t.boom"])
    assert report["status"] == "PASS"
    assert report["accepted"] == ["t.boom", "t.fail"]
    assert all(r.accepted for r in results if r.check in ("t.fail", "t.boom"))
    with pytest.raises(ValueError, match="no check 't.nope'"):
        run_checks(paths, checks([], []), accept=["t.nope"])


@pytest.mark.unit
def test_pass_is_kept_while_its_inputs_are_unchanged(tmp_path: Path) -> None:
    """A scope that passed is not checked again until an input changes or the run asks for all;
    failures are always checked again."""
    paths = DataPaths(tmp_path)
    data = tmp_path / "input.parquet"
    data.write_bytes(b"x")
    calls: list[str] = []
    run_checks(paths, checks([data], calls))
    calls.clear()
    _, results = run_checks(paths, checks([data], calls))
    assert "pass" not in calls and calls.count("fail") == 2
    assert next(r for r in results if r.check == "t.pass").cached
    os.utime(data, (1, 1))
    calls.clear()
    run_checks(paths, checks([data], calls))
    assert "pass" in calls
    calls.clear()
    run_checks(paths, checks([data], calls), rerun=True)
    assert "pass" in calls
