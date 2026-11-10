"""The deep checks (chain.py, canonical.py), which `pmskills validate --deep` runs on every raw
month folder inside the node's allocation, and raw.deep, the check of the production run that
fails while a folder lacks their PASS.

Their passes depend on the folder's files and on CODE only, so a change elsewhere in the package
keeps them: a deep run takes hours, and the production run does not reach the node.
"""

from pathlib import Path

from pmskills.paths import DataPaths
from pmskills.validate import canonical, chain, raw
from pmskills.validate.core import Check, Outcome, fingerprint, results_of

CODE = (
    "validate/chain.py",
    "validate/canonical.py",
    "validate/deep.py",
    "validate/raw.py",
    "contracts.py",
    "download/rpc.py",
)
DEEP_CHECKS: list[Check] = [
    Check("deep.blocks", "error", raw.month_scopes, chain.check_blocks, CODE),
    Check("deep.receipts", "error", raw.month_scopes, chain.check_receipts, CODE),
    Check("deep.canonical", "error", raw.month_scopes, canonical.check_canonical, CODE),
]


def gate_scopes(paths: DataPaths) -> dict[str, list[Path]]:
    """raw.deep's scopes: every raw month folder, with its files and the reports' folder, whose
    time changes with every run, so its result is never kept from an earlier run."""
    reports = [paths.validation_dir] if paths.validation_dir.exists() else []
    return {scope: [*files, *reports] for scope, files in raw.month_scopes(paths).items()}


def lacking(paths: DataPaths, scope: str) -> list[str]:
    """The deep checks whose newest result on the month folder `scope` is not a PASS (or an
    accepted failure) of its current files, each with why."""
    fp = fingerprint(sorted(raw.folder(paths, scope).iterdir()), CODE)
    out = []
    for c in DEEP_CHECKS:
        newest = next(iter(results_of(paths, c.id, scope)), None)
        if newest is None:
            out.append(f"{c.id}: never run")
        elif newest.get("fingerprint") != fp:
            out.append(f"{c.id}: run on other files or code")
        elif newest.get("status") != "PASS" and not newest.get("accepted"):
            out.append(f"{c.id}: {newest.get('detail')}")
    return out


def check_gate(paths: DataPaths, scope: str) -> Outcome:
    """raw.deep on one month folder."""
    why = lacking(paths, scope)
    if why:
        return Outcome(False, f"no deep PASS: {why[0]} (pmskills validate --deep)", {}, why)
    return Outcome(True, "every deep check passed on these files")
