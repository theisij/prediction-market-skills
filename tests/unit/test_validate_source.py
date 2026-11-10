"""Tests of the code a check's passes depend on: the closure of its function's definitions."""

from pathlib import Path

import pytest

from pmskills.validate import chain, raw
from pmskills.validate.source import closure, digest, package_hash, source_hash

PACKAGE = {
    "config.py": "A = 1\nB = 2\n",
    "ui.py": "def progress():\n    return 1\n",
    "helpers.py": (
        "from pmskills import config\nfrom pmskills.ui import progress\n\n"
        "def used():\n    return config.A + progress()\n\n"
        "def unused():\n    return config.B\n"
    ),
    "check.py": (
        "from pmskills.helpers import used\n\nLIMIT = 3\n\n"
        "def run():\n    return used() + LIMIT\n\n"
        "def other():\n    return 0\n"
    ),
}


def package(root: Path, **edits: str) -> Path:
    """The fake package at `root`, with file `name.py` replaced by `edits[name]`."""
    root.mkdir()
    for name, text in PACKAGE.items():
        (root / name).write_text(edits.get(name.removesuffix(".py"), text))
    return root


@pytest.mark.unit
def test_closure_follows_names_imports_and_module_attributes(tmp_path: Path) -> None:
    """A function's closure holds what it uses, directly or through imports and `module.name`,
    but not ui.py's display code nor definitions it never reaches."""
    root = package(tmp_path / "pkg")
    assert closure(("check.py", "run"), root) == {
        ("check.py", "run"),
        ("check.py", "LIMIT"),
        ("helpers.py", "used"),
        ("config.py", "A"),
    }


@pytest.mark.unit
@pytest.mark.parametrize(
    "edit, changes",
    [
        ({"config": "A = 5\nB = 2\n"}, True),
        ({"helpers": PACKAGE["helpers.py"].replace("config.A +", "config.A -")}, True),
        ({"config": "A = 1\nB = 9\n"}, False),
        ({"check": PACKAGE["check.py"] + "\ndef new():\n    return LIMIT\n"}, False),
        ({"ui": "def progress():\n    return 2\n"}, False),
    ],
)
def test_the_hash_changes_with_the_code_used_only(
    tmp_path: Path, edit: dict[str, str], changes: bool
) -> None:
    """A change to a definition the check uses changes its hash; one to any other code keeps it."""
    key = ("check.py", "run")
    before = package(tmp_path / "a")
    after = package(tmp_path / "b", **edit)
    assert (digest(closure(key, before), before) != digest(closure(key, after), after)) is changes


@pytest.mark.unit
def test_the_package_checks_depend_on_their_own_code() -> None:
    """On the package itself: a deep check reaches the freezer reader it reads blocks with, and no
    check reaches the runner or the Gamma settings; a function outside the package (a test's)
    depends on the whole package."""
    blocks = closure(("validate/chain.py", "check_blocks"))
    units = closure(("validate/raw.py", "check_units"))
    assert ("validate/freezer.py", "Table") in blocks
    assert ("download/logs.py", "unit_name") in units
    for keys in (blocks, units):
        assert ("validate/core.py", "run_checks") not in keys
        assert ("config.py", "GAMMA_RATE") not in keys
    assert source_hash(chain.check_blocks) != source_hash(raw.check_units) != package_hash()
    assert source_hash(lambda p, s: None) == package_hash()
