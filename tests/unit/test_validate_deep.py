"""Tests of raw.deep, the gate of the production run on the deep checks."""

from pathlib import Path

import pytest

from pmskills.paths import DataPaths
from pmskills.validate import deep, raw
from pmskills.validate.core import Check, Outcome, run_checks
from tests.unit.test_validate_raw import log_at, month, unit

SCOPE = "trades_v1/2024-01"


def deep_run(paths: DataPaths, ok: bool = True, accept: tuple[str, ...] = ()) -> None:
    """A deep run whose checks, the deep checks' ids and code, give `ok` on every folder."""
    checks = [
        Check(c.id, c.severity, raw.month_scopes, lambda p, s: Outcome(ok, "chain"), c.code)
        for c in deep.DEEP_CHECKS
    ]
    run_checks(paths, checks, accept=accept, latest=False)


@pytest.mark.unit
def test_a_folder_needs_a_deep_pass_of_its_files(tmp_path: Path) -> None:
    """A folder fails raw.deep until every deep check passed on its current files, or its failure
    was accepted; a new unit fails it again."""
    paths = DataPaths(tmp_path)
    d = month(paths, "trades_v1", "2024-01", 100)
    gate = [Check("raw.deep", "error", deep.gate_scopes, deep.check_gate)]
    out = deep.check_gate(paths, SCOPE)
    assert not out.ok and "deep.blocks: never run" in out.detail
    deep_run(paths)
    assert deep.check_gate(paths, SCOPE).ok
    assert run_checks(paths, gate)[0]["status"] == "PASS"
    _, results = run_checks(paths, gate)
    assert not results[0].cached  # it reads the reports, so it is never kept
    unit(d, 120, 129, [log_at(120)])
    assert "run on other files or code" in deep.check_gate(paths, SCOPE).detail
    deep_run(paths, ok=False)
    assert "deep.blocks: chain" in deep.check_gate(paths, SCOPE).detail
    deep_run(paths, ok=False, accept=("deep.blocks", "deep.receipts", "deep.canonical"))
    assert deep.check_gate(paths, SCOPE).ok
    assert deep.lacking(paths, SCOPE) == []
