"""Tests for pmskills.cli."""

from pathlib import Path
from typing import Any

import pytest

from pmskills import cli


@pytest.mark.unit
def test_download_markets_uses_data_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """`pmskills --data-dir D download markets` runs the Gamma download into D."""
    seen: dict[str, Any] = {}
    monkeypatch.setattr(cli, "download_markets", lambda paths, *_: seen.setdefault("paths", paths))
    cli.main(["--data-dir", str(tmp_path), "download", "markets"])
    assert seen["paths"].base_dir == tmp_path
