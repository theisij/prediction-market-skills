"""Tests for pmskills.cli."""

import os
import time
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from typer.testing import CliRunner

from pmskills import cli
from pmskills.paths import DataPaths

runner = CliRunner()


def invoke(*args: str) -> Any:
    """Run `pmskills args` and return the result."""
    return runner.invoke(cli.app, list(args))


@pytest.mark.unit
def test_download_markets_uses_data_dir_and_window(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`pmskills --data-dir D download markets --end-date-min ...` passes D and the window on."""
    seen: dict[str, Any] = {}

    def fake(paths: Any, session: Any, now: Any, **window: Any) -> dict[str, Path]:
        seen.update(paths=paths, **window)
        return {}

    monkeypatch.setattr(cli, "download_markets", fake)
    result = invoke(
        "--data-dir", str(tmp_path), "download", "markets", "--end-date-min", "2025-01-01"
    )
    assert result.exit_code == 0, result.output
    assert seen["paths"].base_dir == tmp_path
    assert seen["end_date_min"] == date(2025, 1, 1)
    assert seen["end_date_max"] is None


@pytest.mark.unit
def test_download_trades_reads_key_connections_and_days(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`download trades` sends the key from the environment, the connections and the days on."""
    seen: dict[str, Any] = {}
    monkeypatch.setenv("GRAPH_API_KEY", "k" * 32)

    def fake(p: Any, s: Any, first: date, last: date, connections: int) -> list[date]:
        seen.update(paths=p, session=s, first=first, last=last, connections=connections)
        return [last]

    monkeypatch.setattr(cli.trades, "download_trades", fake)
    result = invoke(
        "--data-dir", str(tmp_path), "download", "trades", "--connections", "4",
        "--first-day", "2026-04-27", "--last-day", "2026-04-28",
    )  # fmt: skip
    assert result.exit_code == 0, result.output
    assert seen["paths"].base_dir == tmp_path
    assert seen["session"].headers["Authorization"] == "Bearer " + "k" * 32
    assert (seen["first"], seen["last"], seen["connections"]) == (
        date(2026, 4, 27),
        date(2026, 4, 28),
        4,
    )
    assert "k" * 32 not in result.output


@pytest.mark.unit
def test_missing_key_stops_before_any_download(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without a key, `download trades` and `run` exit with a usage error and request nothing."""
    monkeypatch.delenv("GRAPH_API_KEY", raising=False)
    calls: list[str] = []
    monkeypatch.setattr(cli, "download_markets", lambda *a, **k: calls.append("markets"))
    monkeypatch.setattr(cli.trades, "download_trades", lambda *a, **k: calls.append("trades"))
    for args in (["download", "trades"], ["run"]):
        result = invoke(*args)
        assert result.exit_code == 2
        assert "GRAPH_API_KEY is not set" in result.output
    assert calls == []


def fake_stages(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> list[str]:
    """Replace every stage by one that records its name; return the list of names."""
    calls: list[str] = []
    out = tmp_path / "out.parquet"

    def stage(name: str, result: Any) -> Any:
        return lambda *a, **k: calls.append(name) or result

    monkeypatch.setattr(cli, "download_markets", stage("download markets", {}))
    monkeypatch.setattr(cli.trades, "download_trades", stage("download trades", []))
    monkeypatch.setattr(cli, "process_markets", stage("process markets", out))
    monkeypatch.setattr(cli, "process_trades", stage("process trades", [out]))
    monkeypatch.setattr(cli, "process_account_events", stage("process account-events", out))
    monkeypatch.setattr(cli, "write_classifications", stage("classify", [out]))
    return calls


@pytest.mark.unit
def test_process_runs_all_steps_in_order_or_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`process` builds the three tables in order; `process markets` only the first."""
    calls = fake_stages(monkeypatch, tmp_path)
    assert invoke("--data-dir", str(tmp_path), "process").exit_code == 0
    assert calls == ["process markets", "process trades", "process account-events"]
    calls.clear()
    assert invoke("--data-dir", str(tmp_path), "process", "markets").exit_code == 0
    assert calls == ["process markets"]


@pytest.mark.unit
def test_classify_passes_last_month(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """`classify --last` passes the date on."""
    seen: list[Any] = []
    monkeypatch.setattr(cli, "write_classifications", lambda p, last: seen.append(last) or [])
    assert invoke("--data-dir", str(tmp_path), "classify", "--last", "2024-06-30").exit_code == 0
    assert seen == [date(2024, 6, 30)]


@pytest.mark.unit
def test_run_calls_every_stage_in_order(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """`run` downloads, processes and classifies in pipeline order, then prints the summary."""
    monkeypatch.setenv("GRAPH_API_KEY", "k" * 32)
    calls = fake_stages(monkeypatch, tmp_path)
    result = invoke("--data-dir", str(tmp_path), "run")
    assert result.exit_code == 0, result.output
    assert calls == [
        "download markets",
        "download trades",
        "process markets",
        "process trades",
        "process account-events",
        "classify",
    ]
    assert "total" in result.output


@pytest.mark.unit
def test_status_flags_missing_and_stale_tables(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A market table older than its raw files is stale; tables never built are missing."""
    monkeypatch.delenv("GRAPH_API_KEY", raising=False)
    paths = DataPaths(tmp_path)
    paths.raw_markets_dir.mkdir(parents=True)
    paths.interim_dir.mkdir()
    pl.DataFrame({"x": [1, 2, 3]}).write_parquet(paths.interim_markets_file)
    raw = paths.raw_markets_dir / "markets_20261021T120000Z.jsonl.gz"
    raw.write_bytes(b"x")
    later = time.time() + 60
    os.utime(raw, (later, later))
    result = runner.invoke(cli.app, ["--data-dir", str(tmp_path), "status"], env={"COLUMNS": "120"})
    assert result.exit_code == 0, result.output
    lines = {line.split()[0]: line for line in result.output.splitlines() if line.strip()}
    assert "20261021T120000Z" in lines["raw/markets"]
    assert "stale" in lines["interim/markets"] and "3" in lines["interim/markets"]
    assert "missing" in lines["processed"]
    assert "not set" in lines["GRAPH_API_KEY"]
