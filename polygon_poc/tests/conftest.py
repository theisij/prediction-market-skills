"""Put the POC script folders on sys.path; the scripts import their siblings by bare name.

Run from the repo root (extra dependencies, not in CI):
    uv run --with eth-abi --with pycryptodome --with rlp --with trie \
        pytest polygon_poc/tests --no-cov -p no:cacheprovider
"""

import importlib.util
import os
import sys
from types import ModuleType

POC = os.path.join(os.path.dirname(__file__), "..")
FIXTURES = os.path.join(os.path.dirname(__file__), "fixtures")
for d in ["collector", "validation"]:
    sys.path.insert(0, os.path.join(POC, d))


def load_node_fetch() -> ModuleType:
    """node/fetch.py under another name: collector/fetch.py owns the name `fetch`."""
    spec = importlib.util.spec_from_file_location(
        "node_fetch", os.path.join(POC, "node", "fetch.py")
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod
