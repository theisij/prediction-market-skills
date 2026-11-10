"""The check runner: each check tests one rule on one scope and gives PASS or FAIL with its numbers.

A check has an id, a severity and, for each scope (a month folder, a month, a file), the input
files the scope reads. A FAIL of an `error` check blocks the pipeline, unless the run accepts it by
id (`--accept`), which the report records; a FAIL of a `warn` check is reported only. A check that
raises fails, so a crash never passes for a PASS.

A PASS is kept for its scope while the scope's input files are unchanged (names, sizes and
modification times) and the package's code is the same, so a monthly run checks only what
changed; `rerun` checks everything again.

Each run writes validation/<run id>.json and validation/latest.json: the run, its status, every
result and the SHA-256 of every classification file, so a later publish can tell whether a file
changed after its check.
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

from pmskills import ui
from pmskills.download.logs import sha256
from pmskills.paths import DataPaths

MAX_EXAMPLES = 10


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
    severity: str
    scopes: Callable[[DataPaths], dict[str, list[Path]]]
    run: Callable[[DataPaths, str], Outcome]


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
    """SHA-256 of the names, sizes and modification times of `files` and of the package's code: a
    scope's PASS is kept while this is unchanged."""
    h = hashlib.sha256(code_hash().encode())
    for f in sorted(files):
        st = f.stat()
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


def previous_passes(paths: DataPaths) -> dict[tuple[str, str], Result]:
    """The PASS results of the last run, by (check, scope); none without a readable report."""
    try:
        report = json.loads((paths.validation_dir / "latest.json").read_text())
    except (OSError, ValueError):
        return {}
    return {
        (r["check"], r["scope"]): Result(**r) for r in report["results"] if r["status"] == "PASS"
    }


def git_commit() -> str | None:
    """The commit of the package's checkout, or None outside a git checkout."""
    try:
        out = subprocess.run(
            ["git", "-C", str(Path(__file__).parent), "rev-parse", "HEAD"],
            capture_output=True, text=True, timeout=10, check=True,
        )  # fmt: skip
    except (OSError, subprocess.SubprocessError):
        return None
    return out.stdout.strip()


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
    unknown = set(accept) - {c.id for c in checks}
    if unknown:
        raise ValueError(f"--accept: no check {sorted(unknown)[0]!r}")
    kept = {} if rerun else previous_passes(paths)
    tasks = [(c, scope, files) for c in checks for scope, files in c.scopes(paths).items()]
    results = []
    with ui.progress(len(tasks), "checks") as advance:
        for check, scope, files in tasks:
            fp = fingerprint(files)
            old = kept.get((check.id, scope))
            if old is not None and old.fingerprint == fp:
                result = Result(**{**asdict(old), "cached": True, "seconds": 0.0})
            else:
                result = run_one(paths, check, scope, fp)
            result.accepted = result.status == "FAIL" and check.id in accept
            results.append(result)
            advance(info=f"{check.id} {scope}")
    classifications = sorted(paths.processed_dir.glob("classification_*.parquet"))
    finished = datetime.now(UTC)
    run_id = started.strftime("%Y%m%dT%H%M%SZ")
    report = {
        "run_id": run_id,
        "status": "FAIL" if any(r.blocking for r in results) else "PASS",
        "started": started.isoformat(),
        "finished": finished.isoformat(),
        "seconds": (finished - started).total_seconds(),
        "pmskills": version("pmskills"),
        "commit": git_commit(),
        "data_dir": str(paths.base_dir),
        "accepted": sorted(set(accept)),
        "counts": {s: sum(r.status == s for r in results) for s in ("PASS", "FAIL")},
        "outputs": {f.name: sha256(str(f)) for f in classifications},
        "results": [asdict(r) for r in results],
    }
    paths.validation_dir.mkdir(parents=True, exist_ok=True)
    write_json(paths.validation_dir / f"{run_id}.json", report)
    write_json(paths.validation_dir / "latest.json", report)
    return report, results
