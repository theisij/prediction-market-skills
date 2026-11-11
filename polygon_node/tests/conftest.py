"""Put the node's scripts on sys.path.

They run with the package's tests (`uv run pytest`, in CI too); lz4 is in the test group.
"""

import importlib.util
import os
import sys
from types import ModuleType

NODE_DIR = os.path.join(os.path.dirname(__file__), "..")
sys.path.insert(0, NODE_DIR)  # unlz4.py


def load_node_fetch() -> ModuleType:
    """polygon_node/fetch.py, imported by path in a subprocess, which lacks this sys.path."""
    spec = importlib.util.spec_from_file_location("node_fetch", os.path.join(NODE_DIR, "fetch.py"))
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod
