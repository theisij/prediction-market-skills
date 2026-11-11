"""Tests of raw.deep, the gate of the production run on the deep checks."""

from pathlib import Path

import pytest

from pmskills.paths import DataPaths
from pmskills.validate import core, deep
from pmskills.validate.core import Check, Outcome, fingerprint, run_checks
from tests.unit.test_validate_raw import log_at, month, unit

GATE = [Check("raw.deep", "error", deep.gate_scopes, deep.check_gate)]


@pytest.fixture(autouse=True)
def same_code(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every check's code hashes alike, so the stand-ins of deep_run pass for the deep checks."""
    monkeypatch.setattr(core, "source_hash", lambda fn: "deep checks")


def deep_run(paths: DataPaths, ok: bool = True, accept: tuple[str, ...] = ()) -> dict:
    """A deep run whose checks, with the deep checks' ids and scopes, give `ok` on every scope; its
    report."""
    checks = [
        Check(c.id, c.severity, c.scopes, lambda p, s: Outcome(ok, "chain"))
        for c in deep.DEEP_CHECKS
    ]
    return run_checks(paths, checks, accept=accept, latest=False)[0]


@pytest.mark.unit
def test_the_gate_fingerprints_as_the_deep_run(tmp_path: Path) -> None:
    """Each deep result's fingerprint is the one of its check's own scope files and code, which the
    gate compares: after a passing run no month lacks a PASS."""
    paths = DataPaths(tmp_path)
    month(paths, "trades_v1", "2024-01", 100)
    month(paths, "fee_refunds", "2024-01", 100)
    report = deep_run(paths)
    scopes = {c.id: (c.scopes(paths), c.source) for c in deep.DEEP_CHECKS}
    for r in report["results"]:
        files, code = scopes[r["check"]]
        assert r["fingerprint"] == fingerprint(files[r["scope"]], code)
    assert {r["scope"] for r in report["results"]} == {
        "2024-01", "trades_v1/2024-01", "fee_refunds/2024-01",
    }  # fmt: skip
    assert deep.lacking(paths) == {"2024-01": []}


@pytest.mark.unit
def test_a_month_needs_a_deep_pass_of_its_files(tmp_path: Path) -> None:
    """A month fails raw.deep until every deep check passed on its current files, or its failure
    was accepted; a new unit fails it again. A deep run that only keeps passes writes no report."""
    paths = DataPaths(tmp_path)
    d = month(paths, "trades_v1", "2024-01", 100)
    out = deep.check_gate(paths, "all")
    assert not out.ok and "deep.blocks 2024-01: never run" in out.examples[0]
    deep_run(paths)
    assert deep.check_gate(paths, "all").ok
    assert run_checks(paths, GATE)[0]["status"] == "PASS"
    _, results = run_checks(paths, GATE)
    assert not results[0].cached  # it reads the reports, so it is never kept
    reports = len(list(paths.validation_dir.glob("2*.json")))
    deep_run(paths)
    assert len(list(paths.validation_dir.glob("2*.json"))) == reports
    unit(d, 120, 129, [log_at(120)])
    assert "run on other files or code" in deep.lacking(paths)["2024-01"][0]
    deep_run(paths, ok=False)
    assert "deep.blocks 2024-01: chain" in deep.check_gate(paths, "all").examples
    deep_run(paths, ok=False, accept=("deep.blocks", "deep.receipts", "deep.canonical"))
    assert deep.check_gate(paths, "all").ok


@pytest.mark.unit
def test_an_accepted_gate_failure_covers_only_its_months(tmp_path: Path) -> None:
    """Accepting raw.deep while one month lacks its deep run does not accept a later deep FAIL of
    another month, though the count of months lacking a PASS is the same."""
    paths = DataPaths(tmp_path)
    month(paths, "trades_v1", "2024-01", 100)
    month(paths, "trades_v1", "2024-02", 120)

    def deep_month(m: str, ok: bool) -> None:
        """Record the deep checks of month `m` as passed (`ok`) or failed."""
        checks = [
            Check(c.id, c.severity, c.scopes, lambda p, s: Outcome(ok, "chain" if ok else "lost"))
            for c in deep.DEEP_CHECKS
        ]
        run_checks(paths, checks, rerun=True, month=m, latest=False)

    deep_month("2024-01", ok=True)  # 2024-02 never run: accepted once
    assert run_checks(paths, GATE, accept=["raw.deep"])[0]["status"] == "PASS"
    deep_month("2024-02", ok=True)
    deep_month("2024-01", ok=False)  # still one month lacking, but another one
    report, results = run_checks(paths, GATE)
    assert report["status"] == "FAIL" and not results[0].accepted
    assert results[0].observed["months_lacking"] == ["2024-01"]
