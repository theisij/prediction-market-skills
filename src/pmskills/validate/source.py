"""The code a check runs, so that its passes are kept across changes to any other code.

A check's passes depend on its function and on every top-level definition of the package that
function uses, directly or through others: the functions, classes and constants it names, found by
reading the source (`ast`), not by running it. A change to one of them (but to its docstrings,
comments or layout) checks its scopes again; a change to anything else, such as the runner, another check or a
constant it does not read, keeps them. ui.py, which only displays progress, is left out.
A function outside the package, such as a test's, depends on the whole package. The package imports
its modules only by `from pmskills... import` and binds top-level names only by the statements
`module` reads, which a test keeps so.

A definition `name` of the module at `path` (relative to the package) is the key (path, name).
"""

import ast
import copy
import hashlib
from collections.abc import Callable
from functools import cache
from pathlib import Path

ROOT = Path(__file__).parents[1]
DISPLAY = "ui.py"

Key = tuple[str, str]
Module = tuple[dict[str, ast.stmt], dict[str, tuple[str, str | None]]]


@cache
def package_hash() -> str:
    """SHA-256 of every source file of the package."""
    h = hashlib.sha256()
    for f in sorted(ROOT.rglob("*.py")):
        h.update(f.read_bytes())
    return h.hexdigest()


def module_file(root: Path, dotted: str) -> str | None:
    """The file of package module `dotted` (`pmskills.a.b`), relative to the package, or None."""
    rel = "/".join(dotted.split(".")[1:])
    for f in (f"{rel}.py", f"{rel}/__init__.py" if rel else "__init__.py"):
        if (root / f).is_file():
            return f
    return None


@cache
def module(path: str, root: Path = ROOT) -> Module:
    """The top-level definitions of module `path` by name, and the package names it imports
    anywhere in it: local name to (module, name in it, or None for the module itself)."""
    tree = ast.parse((root / path).read_text(encoding="utf-8"))
    defs: dict[str, ast.stmt] = {}
    for node in tree.body:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            defs[node.name] = node
        elif isinstance(node, ast.Assign | ast.AnnAssign):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            defs |= {t.id: node for t in targets if isinstance(t, ast.Name)}
    imports: dict[str, tuple[str, str | None]] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and (node.module or "").split(".")[0] == "pmskills":
            parent = module_file(root, node.module or "")
            for a in node.names:
                sub = module_file(root, f"{node.module}.{a.name}")
                if sub is not None:
                    imports[a.asname or a.name] = (sub, None)
                elif parent is not None:
                    imports[a.asname or a.name] = (parent, a.name)
    return defs, imports


def defined(path: str, name: str, root: Path) -> set[Key]:
    """Where `name` of module `path` is defined: itself, the definition it imports, or, for a name
    found in neither, every definition of the module."""
    defs, imports = module(path, root)
    if name in defs:
        return {(path, name)}
    if name in imports:
        target, inner = imports[name]
        return defined(target, inner, root) if inner else whole(target, root)
    return whole(path, root)


def whole(path: str, root: Path) -> set[Key]:
    """Every top-level definition of module `path`."""
    return {(path, name) for name in module(path, root)[0]}


def uses(key: Key, root: Path) -> set[Key]:
    """The definitions that definition `key` names: of its module, imported from the package, or
    reached through an imported module (`module.name`); a module named bare counts whole."""
    path, name = key
    defs, imports = module(path, root)
    node = defs[name]
    modules = {n: target for n, (target, inner) in imports.items() if inner is None}
    known = defs.keys() | imports.keys()
    out: set[Key] = set()
    attributes = set()
    for n in ast.walk(node):
        if isinstance(n, ast.Attribute) and isinstance(n.value, ast.Name) and n.value.id in modules:
            out |= defined(modules[n.value.id], n.attr, root)
            attributes.add(id(n.value))
    for n in ast.walk(node):
        if isinstance(n, ast.Name) and id(n) not in attributes and n.id in known:
            out |= defined(path, n.id, root)
    return out


def closure(key: Key, root: Path = ROOT) -> set[Key]:
    """Definition `key` and every definition it uses, directly or through others, but ui.py's."""
    todo, seen = [key], set()
    while todo:
        k = todo.pop()
        if k not in seen and k[0] != DISPLAY:
            seen.add(k)
            todo += uses(k, root)
    return seen


def code(node: ast.stmt) -> str:
    """The code of definition `node` as `ast.unparse` writes it: decorators included, docstrings,
    comments and layout not (`ast.dump` would also change with the Python version)."""
    node = copy.deepcopy(node)
    for n in ast.walk(node):
        if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            if ast.get_docstring(n, clean=False) is not None:
                n.body = n.body[1:] or [ast.Pass()]
    return ast.unparse(node)


def digest(keys: set[Key], root: Path = ROOT) -> str:
    """SHA-256 of the code of definitions `keys`."""
    h = hashlib.sha256()
    for path, name in sorted(keys):
        h.update(f"{path}:{name}\0{code(module(path, root)[0][name])}\n".encode())
    return h.hexdigest()


@cache
def source_hash(fn: Callable[..., object]) -> str:
    """SHA-256 of the code `fn` runs: of its definition and every one it uses, for a top-level
    function of the package; of the whole package, for any other."""
    path = module_file(ROOT, fn.__module__) if fn.__module__.startswith("pmskills.") else None
    if path is not None and fn.__qualname__ == fn.__name__ and fn.__name__ in module(path, ROOT)[0]:
        return digest(closure((path, fn.__name__)))
    return package_hash()
