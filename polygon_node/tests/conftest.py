"""Put the validation scripts on sys.path; the scripts import their siblings by bare name.

Run from the repo root (extra dependencies, not in CI):
    uv run --with eth-abi --with pycryptodome --with rlp --with trie --with lz4 \
        pytest polygon_node/tests --no-cov -p no:cacheprovider
"""

import importlib.util
import os
import sys
from types import ModuleType

NODE_DIR = os.path.join(os.path.dirname(__file__), "..")
FIXTURES = os.path.join(os.path.dirname(__file__), "fixtures")
sys.path.insert(0, os.path.join(NODE_DIR, "validation"))
sys.path.insert(0, NODE_DIR)  # unlz4.py


def load_node_fetch() -> ModuleType:
    """polygon_node/fetch.py, imported by path in a subprocess, which lacks this sys.path."""
    spec = importlib.util.spec_from_file_location("node_fetch", os.path.join(NODE_DIR, "fetch.py"))
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod
