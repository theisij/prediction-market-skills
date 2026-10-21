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


@pytest.mark.unit
def test_download_trades_reads_key_and_connections(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`download trades` sends the key from the environment and the connection count on."""
    seen: dict[str, Any] = {}
    monkeypatch.setenv("GRAPH_API_KEY", "k" * 32)
    monkeypatch.setattr(
        cli.trades,
        "download_trades",
        lambda p, s, connections: seen.update(paths=p, session=s, connections=connections),
    )
    cli.main(["--data-dir", str(tmp_path), "download", "trades", "--connections", "4"])
    assert seen["paths"].base_dir == tmp_path
    assert seen["session"].headers["Authorization"] == "Bearer " + "k" * 32
    assert seen["connections"] == 4


@pytest.mark.unit
def test_download_trades_without_key_exits(monkeypatch: pytest.MonkeyPatch) -> None:
    """A missing key stops before any request."""
    monkeypatch.delenv("GRAPH_API_KEY", raising=False)
    with pytest.raises(SystemExit):
        cli.main(["download", "trades"])
