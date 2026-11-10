"""The deep checks (chain.py, canonical.py), which `pmskills validate --deep` runs on every raw
month inside the node's allocation, and raw.deep, the check of the production run that fails
while a month lacks their PASS.

deep.blocks and deep.canonical check a month (`YYYY-MM`, all its layers' folders), so each header
and public call is made once a month; deep.receipts checks each month folder (`layer/YYYY-MM`), as
it compares each layer's logs. Their passes depend on their scope's files and on CODE only, so a
change elsewhere in the package keeps them: a deep run takes hours, and the production run does not
reach the node.
"""

from pathlib import Path

from pmskills.paths import DataPaths
from pmskills.validate import canonical, chain, raw
from pmskills.validate.core import Check, Outcome, fingerprint, newest_results

CODE = (
    "validate/chain.py",
    "validate/canonical.py",
    "validate/freezer.py",
    "validate/deep.py",
    "validate/raw.py",
    "validate/core.py",
    "contracts.py",
    "config.py",
    "paths.py",
    "download/rpc.py",
    "download/logs.py",
)
DEEP_CHECKS: list[Check] = [
    Check("deep.blocks", "error", chain.months, chain.check_blocks, CODE),
    Check("deep.receipts", "error", raw.month_scopes, chain.check_receipts, CODE),
    Check("deep.canonical", "error", chain.months, canonical.check_canonical, CODE),
]


def gate_scopes(paths: DataPaths) -> dict[str, list[Path]]:
    """raw.deep's one scope, every raw folder: their files and the reports' folder, whose time
    changes with every run, so its result is never kept from an earlier run."""
    reports = [paths.validation_dir] if paths.validation_dir.exists() else []
    return {"all": [*(f for files in raw.month_scopes(paths).values() for f in files), *reports]}


def lacking(paths: DataPaths) -> dict[str, list[str]]:
    """Per month with a raw folder, the deep checks whose newest result on one of the month's
    scopes is not a PASS (or an accepted failure) of the scope's current files and the check's
    code, each with why ([] for a month that passed). The scopes, files and code are the checks'
    own, so this fingerprints as the deep run does."""
    newest = newest_results(paths)
    prints: dict[tuple, str] = {}
    out: dict[str, list[str]] = {}
    for c in DEEP_CHECKS:
        for scope, files in c.scopes(paths).items():
            why = out.setdefault(scope[-7:], [])
            r = newest.get((c.id, scope))
            if r is None:
                why.append(f"{c.id} {scope}: never run")
                continue
            key = (tuple(files), c.code)
            if key not in prints:
                prints[key] = fingerprint(files, c.code)
            if r.get("fingerprint") != prints[key]:
                why.append(f"{c.id} {scope}: run on other files or code")
            elif r.get("status") != "PASS" and not r.get("accepted"):
                why.append(f"{c.id} {scope}: {r.get('detail')}")
    return dict(sorted(out.items()))


def check_gate(paths: DataPaths, scope: str) -> Outcome:
    """raw.deep: every raw month has a deep PASS."""
    months = lacking(paths)
    bad = {m: why for m, why in months.items() if why}
    observed = {"months": len(months), "months_lacking": len(bad)}
    if bad:
        examples = [w for why in bad.values() for w in why]
        detail = f"{len(bad)} of {len(months)} months lack a deep PASS (pmskills validate --deep)"
        return Outcome(False, detail, observed, examples)
    return Outcome(True, f"every deep check passed on all {len(months)} months", observed)
