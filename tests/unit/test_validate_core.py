"""Tests of the check runner: statuses, the gate, accepted failures, kept passes and the report."""

import ast
import hashlib
import json
import os
from pathlib import Path

import pytest

from pmskills.paths import DataPaths
from pmskills.validate import core, deep, raw
from pmskills.validate.core import Check, Outcome, baseline, code_hash, fingerprint, run_checks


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
    assert saved["outputs"]["classification_2024-01-31.parquet"]["sha256"] == (
        "2d711642b726b04401627ca9fbac32f5c8530fb1903cc4db02258717921a4881"
    )
    assert len(saved["code_hash"]) == 64 and "dirty" in saved


@pytest.mark.unit
def test_runner_fails_closed(tmp_path: Path) -> None:
    """A check whose scopes cannot be listed, or whose input vanished, fails; a severity other than
    error or warn is refused; a report of another format is ignored, not a crash."""
    paths = DataPaths(tmp_path)

    def broken(p: DataPaths) -> dict[str, list[Path]]:
        raise ValueError("bad file name")

    ok = lambda p, s: Outcome(True, "fine")  # noqa: E731
    gone = tmp_path / "gone.parquet"
    report, results = run_checks(
        paths,
        [
            Check("t.list", "error", broken, ok),
            Check("t.gone", "error", lambda p: {"a": [gone]}, ok),
        ],
    )
    assert report["status"] == "FAIL"
    assert [(r.check, r.scope, r.status) for r in results] == [
        ("t.list", "*", "FAIL"),
        ("t.gone", "a", "FAIL"),
    ]
    assert "bad file name" in results[0].detail
    with pytest.raises(ValueError, match="severity 'Error'"):
        Check("t.x", "Error", broken, ok)  # type: ignore[arg-type]
    latest = paths.validation_dir / "latest.json"
    latest.write_text(
        json.dumps({"results": [{"check": "t.gone", "scope": "a", "status": "PASS", "new": 1}]})
    )
    assert (
        run_checks(paths, [Check("t.ok", "error", lambda p: {"all": []}, ok)])[0]["status"]
        == "PASS"
    )


@pytest.mark.unit
def test_baseline_is_the_newest_passing_or_accepted_result(tmp_path: Path) -> None:
    """A scope's baseline is its newest accepted result, else its oldest pass; none before any
    run."""
    paths = DataPaths(tmp_path)
    assert baseline(paths, "t.x", "a") is None
    paths.validation_dir.mkdir(parents=True)

    def report(name: str, status: str, accepted: bool, n: int) -> None:
        r = {
            "check": "t.x",
            "scope": "a",
            "status": status,
            "accepted": accepted,
            "observed": {"n": n},
        }
        (paths.validation_dir / f"{name}.json").write_text(json.dumps({"results": [r]}))

    report("20260101T000000Z", "PASS", False, 1)
    report("20260201T000000Z", "FAIL", False, 2)
    report("20260215T000000Z", "PASS", False, 4)
    assert baseline(paths, "t.x", "a") == {"n": 1}  # the oldest pass: small steps add up
    report("20260301T000000Z", "FAIL", True, 3)
    assert baseline(paths, "t.x", "a") == {"n": 3}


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
    """A scope that passed is not checked again until an input changes (a small file by its
    content) or the run asks for all; failures are always checked again."""
    paths = DataPaths(tmp_path)
    data = tmp_path / "input.parquet"
    data.write_bytes(b"x")
    calls: list[str] = []
    run_checks(paths, checks([data], calls))
    calls.clear()
    _, results = run_checks(paths, checks([data], calls))
    assert "pass" not in calls and calls.count("fail") == 2
    assert next(r for r in results if r.check == "t.pass").cached
    os.utime(data, (1, 1))  # a small file rewritten unchanged: kept, by its content
    calls.clear()
    run_checks(paths, checks([data], calls))
    assert "pass" not in calls
    data.write_bytes(b"y")
    run_checks(paths, checks([data], calls))
    assert "pass" in calls
    calls.clear()
    run_checks(paths, checks([data], calls), rerun=True)
    assert "pass" in calls


@pytest.mark.unit
def test_an_accepted_failure_stays_accepted_while_it_is_the_same(tmp_path: Path) -> None:
    """Accepting one scope leaves the check's other scopes blocking; a later run that finds the
    same failure keeps it accepted, a different failure of that scope blocks again."""
    paths = DataPaths(tmp_path)
    detail = ["moved 6 pp"]

    def drift(p: DataPaths, scope: str) -> Outcome:
        return Outcome(False, detail[0] if scope == "a" else "other")

    check = [Check("t.drift", "error", lambda p: {"a": [], "b": []}, drift)]
    report, results = run_checks(paths, check, accept=["t.drift:a"])
    assert report["status"] == "FAIL"
    assert [r.accepted for r in results] == [True, False]
    check = [Check("t.drift", "error", lambda p: {"a": []}, drift)]
    assert run_checks(paths, check)[0]["status"] == "PASS"
    detail[0] = "moved 9 pp"
    assert run_checks(paths, check)[0]["status"] == "FAIL"


@pytest.mark.unit
def test_a_classification_file_changed_during_the_run_fails(tmp_path: Path) -> None:
    """A file rewritten while the checks run fails the run, as the report would pair a PASS with
    content no check read."""
    paths = DataPaths(tmp_path)
    paths.processed_dir.mkdir(parents=True)
    f = paths.processed_dir / "classification_2024-01-31.parquet"
    f.write_bytes(b"x")

    def rewrite(p: DataPaths, scope: str) -> Outcome:
        f.write_bytes(b"yy")
        return Outcome(True, "fine")

    report, results = run_checks(paths, [Check("t.ok", "error", lambda p: {"all": []}, rewrite)])
    assert report["status"] == "FAIL"
    assert results[-1].check == "run.outputs" and results[-1].examples == [f.name]


@pytest.mark.unit
def test_a_check_can_depend_on_some_modules_only() -> None:
    """A check's code hash covers the modules it names, so a change elsewhere keeps its passes."""
    root = Path(core.__file__).parents[1]
    names = ("contracts.py",)
    assert code_hash(names) == hashlib.sha256((root / "contracts.py").read_bytes()).hexdigest()
    assert code_hash(names) != code_hash()
    assert fingerprint([], names) != fingerprint([])


def imported(module: str, root: Path, seen: set[str] | None = None) -> set[str]:
    """`module` (a path relative to the package) and the package modules it imports, directly or
    through others."""
    seen = set() if seen is None else seen
    seen.add(module)
    for n in ast.walk(ast.parse((root / module).read_text())):
        if isinstance(n, ast.ImportFrom) and (n.module or "").split(".")[0] == "pmskills":
            base = "/".join(n.module.split(".")[1:])  # type: ignore[union-attr]
            names = [f"{base}/{a.name}" if base else a.name for a in n.names] + [base]
        elif isinstance(n, ast.Import):
            names = [
                "/".join(a.name.split(".")[1:]) for a in n.names if a.name.startswith("pmskills.")
            ]
        else:
            continue
        for m in (f"{name}.py" for name in names if name):
            if (root / m).is_file() and m not in seen:
                imported(m, root, seen)
    return seen


@pytest.mark.unit
@pytest.mark.parametrize(
    "module, code", [("validate/raw.py", raw.CODE), ("validate/deep.py", deep.CODE)]
)
def test_a_checks_code_covers_what_it_imports(module: str, code: tuple[str, ...]) -> None:
    """A check that names its modules names every package module it runs, so a change to one of
    them checks its scopes again; ui.py, which only displays progress, need not be named."""
    root = Path(core.__file__).parents[1]
    assert imported(module, root) - {"ui.py"} <= set(code)


@pytest.mark.unit
def test_runs_of_a_month_keep_each_others_passes(tmp_path: Path) -> None:
    """A run of one month's scopes without latest.json (a deep run) checks only that month, and
    the newest PASS of a scope in any report is kept, even after runs of other checks."""
    paths = DataPaths(tmp_path)
    calls: list[str] = []

    def run(p: DataPaths, scope: str) -> Outcome:
        calls.append(scope)
        return Outcome(True, "fine")

    deep = [Check("t.deep", "error", lambda p: {"v1/2024-01": [], "v1/2024-02": []}, run)]
    report, results = run_checks(paths, deep, month="2024-01", latest=False)
    assert calls == ["v1/2024-01"] and [r.scope for r in results] == ["v1/2024-01"]
    assert not (paths.validation_dir / "latest.json").exists() and report["outputs"] == {}
    run_checks(paths, checks([], []))  # a production run in between
    calls.clear()
    _, results = run_checks(paths, deep, latest=False)
    assert calls == ["v1/2024-02"] and results[0].cached


@pytest.mark.unit
def test_a_pass_to_recheck_runs_again_and_the_index_holds_the_newest(tmp_path: Path) -> None:
    """A PASS whose numbers say `recheck` is not kept; the index of the reports holds each check
    and scope's newest result."""
    paths = DataPaths(tmp_path)
    calls: list[str] = []

    def run(p: DataPaths, scope: str) -> Outcome:
        calls.append(scope)
        return Outcome(True, "for now", {"recheck": len(calls) == 1})

    c = [Check("t.tail", "error", lambda p: {"2024-01": []}, run)]
    run_checks(paths, c, latest=False)
    assert core.newest_results(paths)[("t.tail", "2024-01")]["observed"] == {"recheck": True}
    _, results = run_checks(paths, c, latest=False)
    assert len(calls) == 2 and not results[0].cached
    assert core.newest_results(paths)[("t.tail", "2024-01")]["observed"] == {"recheck": False}
    _, results = run_checks(paths, c, latest=False)
    assert len(calls) == 2 and results[0].cached
