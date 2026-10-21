"""Tests for pmskills.cli."""

from datetime import date
from pathlib import Path
from typing import Any

import pytest

from pmskills import cli


@pytest.mark.unit
def test_download_markets_uses_data_dir_and_window(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`pmskills --data-dir D download markets --end-date-min ...` passes D and the window on."""
    seen: dict[str, Any] = {}

    def fake(paths: Any, session: Any, now: Any, **window: Any) -> None:
        seen.update(paths=paths, **window)

    monkeypatch.setattr(cli, "download_markets", fake)
    cli.main(["--data-dir", str(tmp_path), "download", "markets", "--end-date-min", "2025-01-01"])
    assert seen["paths"].base_dir == tmp_path
    assert seen["end_date_min"] == date(2025, 1, 1)
    assert seen["end_date_max"] is None
