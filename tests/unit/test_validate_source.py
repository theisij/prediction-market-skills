"""Tests of the code a check's passes depend on: the closure of its function's definitions."""

import ast
from pathlib import Path

import pytest

from pmskills.validate import CHECKS, chain, deep, raw
from pmskills.validate.source import ROOT, closure, digest, module_file, package_hash, source_hash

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
        ({"helpers": PACKAGE["helpers.py"].replace("def used", "@staticmethod\ndef used")}, True),
        ({"config": "A = 1\nB = 9\n"}, False),
        (
            {"helpers": PACKAGE["helpers.py"].replace("progress()\n", "progress()  # sum\n", 1)},
            False,
        ),
        ({"helpers": PACKAGE["helpers.py"].replace("():\n", '():\n    """Doc."""\n', 1)}, False),
        ({"check": PACKAGE["check.py"] + "\ndef new():\n    return LIMIT\n"}, False),
        ({"ui": "def progress():\n    return 2\n"}, False),
    ],
)
def test_the_hash_changes_with_the_code_used_only(
    tmp_path: Path, edit: dict[str, str], changes: bool
) -> None:
    """A change to a definition the check uses changes its hash, decorators included; one to its
    docstring, comments or layout, or to any other code, keeps it."""
    key = ("check.py", "run")
    before = package(tmp_path / "a")
    after = package(tmp_path / "b", **edit)
    assert (digest(closure(key, before), before) != digest(closure(key, after), after)) is changes


@pytest.mark.unit
def test_names_resolve_through_re_exports_and_bare_modules(tmp_path: Path) -> None:
    """A name imported from a module that imports it resolves to its definition, and a module
    used bare, not as `module.name`, counts whole (its definitions, not its imports)."""
    root = tmp_path / "pkg"
    root.mkdir()
    (root / "a.py").write_text(
        "from pmskills import b\nfrom pmskills.b import f\n\n"
        "def g():\n    return f() + h(b)\n\ndef h(m):\n    return 0\n"
    )
    (root / "b.py").write_text("from pmskills.c import f\n\nX = 1\nY = 2\n")
    (root / "c.py").write_text("def f():\n    return 1\n\ndef unused():\n    return 2\n")
    assert closure(("a.py", "g"), root) == {
        ("a.py", "g"), ("a.py", "h"), ("c.py", "f"), ("b.py", "X"), ("b.py", "Y"),
    }  # fmt: skip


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


@pytest.mark.unit
def test_the_package_binds_and_imports_names_only_as_read() -> None:
    """The package imports its modules only by `from pmskills... import`, and the modules the
    checks use bind each top-level name once, by a statement `source.module` reads: otherwise a
    definition a check uses could be missed, and its passes kept across a change to it."""
    for f in ROOT.rglob("*.py"):
        for n in ast.walk(ast.parse(f.read_text())):
            plain = isinstance(n, ast.Import) and any(
                a.name.startswith("pmskills") for a in n.names
            )
            relative = isinstance(n, ast.ImportFrom) and n.level > 0
            assert not plain and not relative, f"{f.relative_to(ROOT)}:{n.lineno}"
    kinds = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Import, ast.ImportFrom)
    for c in CHECKS + deep.DEEP_CHECKS:
        key = (module_file(ROOT, c.run.__module__) or "", c.run.__name__)
        for path in {path for path, _ in closure(key)}:
            bound: list[str] = []
            for node in ast.parse((ROOT / path).read_text()).body:
                where = f"{path}:{node.lineno}"
                if isinstance(node, ast.Assign | ast.AnnAssign):
                    targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                    assert all(isinstance(t, ast.Name) for t in targets), where
                    bound += [t.id for t in targets if isinstance(t, ast.Name)]
                elif isinstance(node, kinds):
                    bound += [node.name] if hasattr(node, "name") else []
                else:  # a docstring
                    assert isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant), (
                        where
                    )
            assert len(bound) == len(set(bound)), path
