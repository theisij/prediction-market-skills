"""The check runner: each check tests one rule on one scope and gives PASS or FAIL with its numbers.

A check has an id, a severity and, for each scope (a month folder, a month, a file), the input
files the scope reads. A FAIL of an `error` check blocks the pipeline, unless the run accepts it
(`--accept CHECK` or `--accept CHECK:SCOPE`), which the report records; a later run that finds the
same failure (same detail, numbers and examples, the examples in any order) keeps it accepted,
so an accepted failure does not block every later run; a failure of the runner itself (inputs
that cannot be read) is never carried over. A FAIL of a `warn` check is reported only. A check that
raises fails, so a crash never passes for a PASS.

A PASS is kept for its scope while it is the newest result of its check and scope in the reports,
the scope's input files are unchanged (names, sizes and modification times; the content of small
files, such as a folder's _range.json and manifest) and the code the check runs is the same (its
function and every definition of the package it uses, source.py), so a monthly run checks only what
changed and a change to other code keeps the passes; `rerun` checks everything again. A PASS whose
numbers hold `"recheck": true` is not kept: it verified what it could for now (deep.canonical's
blocks past Ethereum's newest checkpoint) and is checked again next run.

Each run writes validation/<run id>.json (but for a deep run that only kept passes) and, but for a
deep run, validation/latest.json: the run, its status, the
commit and code hash it ran, every result, and the SHA-256, size and modification time of every
classification file, so a later publish can tell whether a file changed after its check. A check
that compares with the past reads the newest passing or accepted result of its scope in these
reports (`baseline`).
"""

import contextlib
import hashlib
import json
import os
import stat
import subprocess
import time
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from functools import cache
from importlib.metadata import version
from pathlib import Path
from typing import Literal, get_args

from pmskills import ui
from pmskills.download.logs import sha256
from pmskills.paths import DataPaths
from pmskills.validate.source import package_hash, source_hash

MAX_EXAMPLES = 10
SMALL_FILE = 1 << 16  # bytes; a scope's smaller inputs are fingerprinted by their content
STAT_WORKERS = 32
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

    @property
    def source(self) -> str:
        """SHA-256 of the code its passes depend on (`source.source_hash`)."""
        return source_hash(self.run)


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


def fingerprint(files: Sequence[Path], code: str = "") -> str:
    """SHA-256 of the code (`code`, a check's `source`; none: the whole package) and of `files`:
    the name, size and modification
    time of each, or its content when it is a file under SMALL_FILE bytes, so rewriting a small
    control file unchanged keeps the scope's PASS. A scope's PASS is kept while this is
    unchanged. The files are stat'ed STAT_WORKERS at a time, as a stat on GPFS waits on the
    network (a run that keeps every PASS stats the 110k raw files several times)."""

    def one(f: Path) -> bytes:
        """The part of one file."""
        st = f.stat()
        if stat.S_ISREG(st.st_mode) and st.st_size < SMALL_FILE:
            return f"{f}\0".encode() + hashlib.sha256(f.read_bytes()).digest() + b"\n"
        return f"{f}\0{st.st_size}\0{st.st_mtime_ns}\n".encode()

    h = hashlib.sha256((code or package_hash()).encode())
    pool = ThreadPoolExecutor(STAT_WORKERS)
    try:
        for part in pool.map(one, sorted(files)):
            h.update(part)
    finally:  # a file that vanished, or Ctrl-C, stops the stats still queued
        pool.shutdown(cancel_futures=True)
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
    """The newest result of each check and scope in the reports, by (check, scope), where it is a
    PASS this code can read (not after a change to Result; the code hash then reruns every check
    anyway). Reading every report, not only the last, keeps the passes of the deep runs, which
    check one month each, and of the production runs apart."""
    out = {}
    for key, r in newest_results(paths).items():
        if r.get("status") == "PASS":
            with contextlib.suppress(TypeError):
                out[key] = Result(**r)
    return out


@cache
def load_report(version: tuple[str, int]) -> dict | None:
    """The report at a (path, modification time), read once (None when unreadable)."""
    return read_report(Path(version[0]))


def report_versions(paths: DataPaths) -> tuple[tuple[str, int], ...]:
    """Every run's report as (path, modification time), newest first."""
    files = sorted(paths.validation_dir.glob("2*.json"), reverse=True)
    return tuple((str(f), f.stat().st_mtime_ns) for f in files)


def history(paths: DataPaths) -> list[dict]:
    """Every run's report, newest first; each is read once while it is unchanged."""
    reports = (load_report(v) for v in report_versions(paths))
    return [r for r in reports if r is not None]


@cache
def result_index(versions: tuple[tuple[str, int], ...]) -> dict[tuple[str, str], dict]:
    """The newest result of each (check, scope) in the reports `versions` (newest first), in one
    pass over them; built once while the reports are unchanged."""
    out: dict[tuple[str, str], dict] = {}
    for v in versions:
        for r in (load_report(v) or {}).get("results", []):
            out.setdefault((r.get("check"), r.get("scope")), r)
    return out


def newest_results(paths: DataPaths) -> dict[tuple[str, str], dict]:
    """The newest result of each (check, scope) in the reports."""
    return result_index(report_versions(paths))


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
    the same detail, numbers and examples (in any order), so another failure with the same counts is not
    accepted. A failure of the runner (no fingerprint: the scopes or inputs could not be read, or
    the classification files changed during the run) is never carried over."""
    if not result.fingerprint:
        return False
    for r in results_of(paths, result.check, result.scope):
        if r.get("accepted"):
            same = (r.get("detail"), r.get("observed"), sorted(r.get("examples") or []))
            return same == (result.detail, result.observed, sorted(result.examples))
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
    paths: DataPaths,
    checks: Sequence[Check],
    rerun: bool = False,
    accept: Sequence[str] = (),
    month: str | None = None,
    latest: bool = True,
) -> tuple[dict, list[Result]]:
    """Run every check on every scope, or on the scopes of `month` (`layer/YYYY-MM`), reusing the
    newest PASS of a scope whose inputs are unchanged unless `rerun`; failures of the check ids in
    `accept` do not block. Write the report and return it with the results. `latest` also writes
    latest.json, the production run that `status` and `publish` read, with the classification
    files; a deep run, which checks the raw folders only, does neither, and writes no report when
    it kept every result."""
    started = datetime.now(UTC)
    unknown = {a.split(":")[0] for a in accept} - {c.id for c in checks}
    if unknown:
        raise ValueError(f"--accept: no check {sorted(unknown)[0]!r}")
    last = read_report(paths.validation_dir / "latest.json") or {}
    before = output_files(paths, last.get("outputs", {})) if latest else {}
    kept = {} if rerun else previous_passes(paths)
    results, tasks = [], []
    for c in checks:
        try:
            tasks += [
                (c, scope, files)
                for scope, files in c.scopes(paths).items()
                if month is None or scope.rsplit("/", 1)[-1] == month
            ]
        except Exception as e:  # noqa: BLE001 - fail closed, as in run_one
            results.append(Result(c.id, "*", c.severity, "FAIL", f"listing the scopes raised {e!r}",
                                  {}, [], 0.0, ""))  # fmt: skip
    with ui.progress(len(tasks), "checks") as advance:
        for check, scope, files in tasks:
            try:
                fp = fingerprint(files, check.source)
            except Exception as e:  # noqa: BLE001 - fail closed, as in run_one
                fp = ""  # an OSError: an input vanished, as when a download runs at the same time
                result = Result(check.id, scope, check.severity, "FAIL",
                                f"reading the inputs raised {e!r}", {}, [], 0.0, fp)  # fmt: skip
            else:
                old = kept.get((check.id, scope))
                if old is not None and old.fingerprint == fp and not old.observed.get("recheck"):
                    result = Result(**{**asdict(old), "cached": True, "seconds": 0.0})
                else:
                    result = run_one(paths, check, scope, fp)
            results.append(result)
            advance(info=f"{check.id} {scope}")
    outputs = output_files(paths, before) if latest else {}
    if outputs != before:  # the report would pair a PASS with a file that was not checked
        changed = sorted(k for k in {*outputs, *before} if outputs.get(k) != before.get(k))
        results.append(Result("run.outputs", "*", "error", "FAIL",
                              "classification files changed during the run: run validate again",
                              {"changed": len(changed)}, changed[:MAX_EXAMPLES], 0.0, ""))  # fmt: skip
    for r in results:
        r.accepted = r.status == "FAIL" and (accepts(accept, r) or accepted_before(paths, r))
    finished = datetime.now(UTC)
    run_id = f"{started:%Y%m%dT%H%M%S%fZ}-{os.getpid()}"  # runs at once, as node_validate.sh starts
    report = {
        "run_id": run_id,
        "status": "FAIL" if any(r.blocking for r in results) else "PASS",
        "started": started.isoformat(),
        "finished": finished.isoformat(),
        "seconds": (finished - started).total_seconds(),
        "pmskills": version("pmskills"),
        "commit": git("rev-parse", "HEAD"),
        "dirty": None if (status := git("status", "--porcelain")) is None else bool(status),
        "code_hash": package_hash(),
        "data_dir": str(paths.base_dir),
        "accepted": sorted(set(accept)),
        "counts": {s: sum(r.status == s for r in results) for s in ("PASS", "FAIL")},
        "outputs": outputs,
        "results": [asdict(r) for r in results],
    }
    if not latest and all(r.cached for r in results):
        return report, results  # a deep run that only kept passes: nothing new to record
    paths.validation_dir.mkdir(parents=True, exist_ok=True)
    write_json(paths.validation_dir / f"{run_id}.json", report)
    if latest:
        write_json(paths.validation_dir / "latest.json", report)
    return report, results
