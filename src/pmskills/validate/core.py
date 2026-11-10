"""The check runner: each check tests one rule on one scope and gives PASS or FAIL with its numbers.

A check has an id, a severity and, for each scope (a month folder, a month, a file), the input
files the scope reads. A FAIL of an `error` check blocks the pipeline, unless the run accepts it
(`--accept CHECK` or `--accept CHECK:SCOPE`), which the report records; a later run that finds the
same failure (same detail and numbers) keeps it accepted, so an accepted failure does not block
every later run. A FAIL of a `warn` check is reported only. A check that
raises fails, so a crash never passes for a PASS.

A PASS is kept for its scope while the scope's input files are unchanged (names, sizes and
modification times; the content of small files, such as a folder's _range.json and manifest) and
the package's code is the same, so a monthly run checks only what
changed; `rerun` checks everything again.

Each run writes validation/<run id>.json and validation/latest.json: the run, its status, the
commit and code hash it ran, every result, and the SHA-256, size and modification time of every
classification file, so a later publish can tell whether a file changed after its check. A check
that compares with the past reads the newest passing or accepted result of its scope in these
reports (`baseline`).
"""

import hashlib
import json
import os
import subprocess
import time
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from functools import cache
from importlib.metadata import version
from pathlib import Path
from typing import Literal, get_args

from pmskills import ui
from pmskills.download.logs import sha256
from pmskills.paths import DataPaths

MAX_EXAMPLES = 10
SMALL_FILE = 1 << 16  # bytes; a scope's smaller inputs are fingerprinted by their content
Severity = Literal["error", "warn"]


@dataclass
class Outcome:
    """What a check found on one scope: whether it holds, a one-line detail, its numbers and up to
    MAX_EXAMPLES examples of what broke it."""

    ok: bool
    detail: str
    observed: dict = field(default_factory=dict)
    examples: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class Check:
    """A rule: its id (layer.rule), `error` or `warn`, its scopes with their input files, and the
    function that tests one scope."""

    id: str
    severity: Severity
    scopes: Callable[[DataPaths], dict[str, list[Path]]]
    run: Callable[[DataPaths, str], Outcome]

    def __post_init__(self) -> None:
        """Refuse a severity other than `error` or `warn`, which would never block."""
        if self.severity not in get_args(Severity):
            raise ValueError(f"check {self.id}: severity {self.severity!r}")


@dataclass
class Result:
    """One check on one scope, as the report holds it."""

    check: str
    scope: str
    severity: str
    status: str
    detail: str
    observed: dict
    examples: list[str]
    seconds: float
    fingerprint: str
    cached: bool = False
    accepted: bool = False

    @property
    def blocking(self) -> bool:
        """Whether this result fails the run: an error check that failed and was not accepted."""
        return self.status == "FAIL" and self.severity == "error" and not self.accepted


@cache
def code_hash() -> str:
    """SHA-256 of the package's source files, so a change to a check or to the code it calls
    checks every scope again."""
    h = hashlib.sha256()
    for f in sorted(Path(__file__).parents[1].rglob("*.py")):
        h.update(f.read_bytes())
    return h.hexdigest()


def fingerprint(files: Sequence[Path]) -> str:
    """SHA-256 of the package's code and of `files`: the name, size and modification time of each,
    or its content when it is a file under SMALL_FILE bytes, so rewriting a small control file
    unchanged keeps the scope's PASS. A scope's PASS is kept while this is unchanged."""
    h = hashlib.sha256(code_hash().encode())
    for f in sorted(files):
        st = f.stat()
        if f.is_file() and st.st_size < SMALL_FILE:
            h.update(f"{f}\0".encode() + hashlib.sha256(f.read_bytes()).digest() + b"\n")
        else:
            h.update(f"{f}\0{st.st_size}\0{st.st_mtime_ns}\n".encode())
    return h.hexdigest()


def run_one(paths: DataPaths, check: Check, scope: str, fp: str) -> Result:
    """Run `check` on `scope`, timed; an exception is a FAIL with the error as its detail."""
    t0 = time.perf_counter()
    try:
        out = check.run(paths, scope)
    except Exception as e:  # noqa: BLE001 - fail closed: a check that cannot run does not pass
        out = Outcome(False, f"the check raised {e!r}")
    return Result(
        check.id, scope, check.severity, "PASS" if out.ok else "FAIL", out.detail, out.observed,
        out.examples[:MAX_EXAMPLES], time.perf_counter() - t0, fp,
    )  # fmt: skip


def read_report(path: Path) -> dict | None:
    """The report at `path`, or None when it is missing or unreadable."""
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return None


def previous_passes(paths: DataPaths) -> dict[tuple[str, str], Result]:
    """The PASS results of the last run, by (check, scope); none without a report this code can
    read, as after a change to Result (the code hash then reruns every check anyway)."""
    report = read_report(paths.validation_dir / "latest.json")
    try:
        return {
            (r["check"], r["scope"]): Result(**r)
            for r in report["results"]  # type: ignore[index]
            if r["status"] == "PASS"
        }
    except (TypeError, KeyError):
        return {}


@cache
def load_reports(files: tuple[tuple[str, int], ...]) -> list[dict]:
    """The readable reports among `files` (path, modification time), in that order."""
    return [r for f, _ in files if (r := read_report(Path(f))) is not None]


def history(paths: DataPaths) -> list[dict]:
    """Every run's report, newest first; each is read once while it is unchanged."""
    files = sorted(paths.validation_dir.glob("2*.json"), reverse=True)
    return load_reports(tuple((str(f), f.stat().st_mtime_ns) for f in files))


def results_of(paths: DataPaths, check: str, scope: str) -> list[dict]:
    """Every result of `check` on `scope` in the reports, newest first."""
    return [
        r
        for report in history(paths)
        for r in report.get("results", [])
        if (r.get("check"), r.get("scope")) == (check, scope)
    ]


def baseline(paths: DataPaths, check: str, scope: str) -> dict | None:
    """What a check that compares with the past compares with: the numbers of the newest accepted
    result of `check` on `scope`, else of its oldest PASS, so a rise in small steps that each pass
    still adds up; None before any."""
    oldest = None
    for r in results_of(paths, check, scope):
        if r.get("accepted"):
            return r["observed"]
        if r.get("status") == "PASS":
            oldest = r["observed"]
    return oldest


def accepted_before(paths: DataPaths, result: Result) -> bool:
    """Whether the newest accepted failure of the result's check and scope is this same failure:
    the same detail and numbers."""
    for r in results_of(paths, result.check, result.scope):
        if r.get("accepted"):
            return (r.get("detail"), r.get("observed")) == (result.detail, result.observed)
    return False


def accepts(accept: Sequence[str], result: Result) -> bool:
    """Whether `--accept` entries (CHECK or CHECK:SCOPE) accept a failed `result`."""
    return any(a == result.check or a == f"{result.check}:{result.scope}" for a in accept)


def git(*args: str) -> str | None:
    """The output of a git command in the package's checkout, or None outside a git checkout."""
    try:
        out = subprocess.run(
            ["git", "-C", str(Path(__file__).parent), *args],
            capture_output=True, text=True, timeout=10, check=True,
        )  # fmt: skip
    except (OSError, subprocess.SubprocessError):
        return None
    return out.stdout.strip()


def output_files(paths: DataPaths, before: dict) -> dict[str, dict]:
    """The SHA-256, size and modification time of every classification file; a file whose size
    and time match `before` (the last report's) keeps its SHA-256 without being read."""
    out = {}
    for f in sorted(paths.processed_dir.glob("classification_*.parquet")):
        st = f.stat()
        old = before.get(f.name)
        same = isinstance(old, dict) and (old.get("size"), old.get("mtime_ns")) == (
            st.st_size, st.st_mtime_ns
        )  # fmt: skip
        digest = old["sha256"] if same else sha256(str(f))  # type: ignore[index]
        out[f.name] = {"sha256": digest, "size": st.st_size, "mtime_ns": st.st_mtime_ns}
    return out


def write_json(path: Path, data: dict) -> None:
    """Write `data` to `path` through a file renamed into place."""
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    tmp.write_text(json.dumps(data, indent=1))
    tmp.rename(path)


def run_checks(
    paths: DataPaths, checks: Sequence[Check], rerun: bool = False, accept: Sequence[str] = ()
) -> tuple[dict, list[Result]]:
    """Run every check on every scope, reusing the last run's PASS of a scope whose inputs are
    unchanged unless `rerun`; failures of the check ids in `accept` do not block. Write the report
    and return it with the results."""
    started = datetime.now(UTC)
    unknown = {a.split(":")[0] for a in accept} - {c.id for c in checks}
    if unknown:
        raise ValueError(f"--accept: no check {sorted(unknown)[0]!r}")
    last = read_report(paths.validation_dir / "latest.json") or {}
    before = output_files(paths, last.get("outputs", {}))
    kept = {} if rerun else previous_passes(paths)
    results, tasks = [], []
    for c in checks:
        try:
            tasks += [(c, scope, files) for scope, files in c.scopes(paths).items()]
        except Exception as e:  # noqa: BLE001 - fail closed, as in run_one
            results.append(Result(c.id, "*", c.severity, "FAIL", f"listing the scopes raised {e!r}",
                                  {}, [], 0.0, ""))  # fmt: skip
    with ui.progress(len(tasks), "checks") as advance:
        for check, scope, files in tasks:
            try:
                fp = fingerprint(files)
            except OSError as e:  # an input vanished, as when a download runs at the same time
                fp = ""
                result = Result(check.id, scope, check.severity, "FAIL",
                                f"reading the inputs raised {e!r}", {}, [], 0.0, fp)  # fmt: skip
            else:
                old = kept.get((check.id, scope))
                if old is not None and old.fingerprint == fp:
                    result = Result(**{**asdict(old), "cached": True, "seconds": 0.0})
                else:
                    result = run_one(paths, check, scope, fp)
            results.append(result)
            advance(info=f"{check.id} {scope}")
    outputs = output_files(paths, before)
    if outputs != before:  # the report would pair a PASS with a file that was not checked
        changed = sorted(k for k in {*outputs, *before} if outputs.get(k) != before.get(k))
        results.append(Result("run.outputs", "*", "error", "FAIL",
                              "classification files changed during the run: run validate again",
                              {"changed": len(changed)}, changed[:MAX_EXAMPLES], 0.0, ""))  # fmt: skip
    for r in results:
        r.accepted = r.status == "FAIL" and (accepts(accept, r) or accepted_before(paths, r))
    finished = datetime.now(UTC)
    run_id = started.strftime("%Y%m%dT%H%M%S%fZ")
    report = {
        "run_id": run_id,
        "status": "FAIL" if any(r.blocking for r in results) else "PASS",
        "started": started.isoformat(),
        "finished": finished.isoformat(),
        "seconds": (finished - started).total_seconds(),
        "pmskills": version("pmskills"),
        "commit": git("rev-parse", "HEAD"),
        "dirty": None if (status := git("status", "--porcelain")) is None else bool(status),
        "code_hash": code_hash(),
        "data_dir": str(paths.base_dir),
        "accepted": sorted(set(accept)),
        "counts": {s: sum(r.status == s for r in results) for s in ("PASS", "FAIL")},
        "outputs": outputs,
        "results": [asdict(r) for r in results],
    }
    paths.validation_dir.mkdir(parents=True, exist_ok=True)
    write_json(paths.validation_dir / f"{run_id}.json", report)
    write_json(paths.validation_dir / "latest.json", report)
    return report, results
