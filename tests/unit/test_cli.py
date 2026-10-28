"""Tests for pmskills.cli."""

import json
import math
import os
import shutil
import time
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from typer.testing import CliRunner

from pmskills import cli
from pmskills.config import BUILD_VERSIONS
from pmskills.exchange_v2.fetch import unit_name
from pmskills.paths import DataPaths

runner = CliRunner()


@pytest.fixture(autouse=True)
def no_env_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Point the CLI at a .env file in the test folder, so the repo's own .env is never read."""
    env_file = tmp_path / ".env"
    monkeypatch.setattr(cli, "ENV_FILE", env_file)
    return env_file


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
        """Record the paths and the window; write nothing."""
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
        """Record the arguments; download nothing."""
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
def test_download_trades_exchange_v2_passes_rpc_and_workers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`download trades-exchange-v2` fetches into raw/trades_exchange_v2/ from the given node,
    with no Graph API key."""
    seen: list[Any] = []

    def fake(url: str, raw: Path, first: date, unit: int, workers: int, on_unit: Any) -> list[Path]:
        """Record the arguments and report one unit; fetch nothing."""
        seen.extend([url, raw, first, workers])
        on_unit({"last": 100})
        return []

    monkeypatch.delenv("GRAPH_API_KEY", raising=False)
    monkeypatch.setattr(cli, "fetch_months", fake)
    result = invoke(
        "--data-dir", str(tmp_path), "download", "trades-exchange-v2",
        "--rpc", "http://node:8545", "--workers", "4",
    )  # fmt: skip
    assert result.exit_code == 0, result.output
    paths = DataPaths(tmp_path)
    assert seen == ["http://node:8545", paths.raw_trades_exchange_v2_dir, date(2026, 4, 1), 4]


@pytest.mark.unit
def test_download_fee_refunds_covers_the_exchange_v1_months(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`download fee-refunds` fetches FeeRefunded logs into raw/fee_refunds/ for the months of the
    downloaded exchange V1 days, or the sample's months when none is downloaded."""
    seen: list[Any] = []

    def fake(url: str, raw: Path, first: date, unit: int, workers: int, on_unit: Any,
             source: str, last_month: date) -> list[Path]:  # fmt: skip
        """Record the arguments; fetch nothing."""
        seen.extend([url, raw, first, source, last_month])
        return []

    monkeypatch.setattr(cli, "fetch_months", fake)
    result = invoke("--data-dir", str(tmp_path), "download", "fee-refunds", "--rpc", "http://n")
    assert result.exit_code == 0, result.output
    assert seen == ["http://n", DataPaths(tmp_path).raw_fee_refunds_dir, date(2023, 1, 1),
                    "fee_refunded", date(2026, 4, 1)]  # fmt: skip
    for day in ("2022-12-31", "2026-05-01"):
        raw = DataPaths(tmp_path).raw_trades_dir / day[:7] / f"trades_{day}.jsonl.gz"
        raw.parent.mkdir(parents=True)
        raw.write_bytes(b"")
    assert cli.refund_months(DataPaths(tmp_path)) == (date(2022, 12, 1), date(2026, 5, 1))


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
        """A stage that records `name` and returns `result`."""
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
def test_process_force_starts_rebuilds_of_its_steps(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`--force`, before or after a step, writes the rebuild markers of the layers the step
    builds before it runs; without it, none are written."""
    fake_stages(monkeypatch, tmp_path)
    versions = DataPaths(tmp_path).version_file("markets").parent

    def forced(*args: str) -> set[str]:
        """The layers whose rebuild `process *args` starts."""
        shutil.rmtree(versions, ignore_errors=True)
        assert invoke("--data-dir", str(tmp_path), "process", *args).exit_code == 0
        return {f.name for f in versions.iterdir()} if versions.exists() else set()

    trade_layers = {"trades_exchange_v1", "trades_exchange_v2", "trades"}
    assert forced("--force") == set(BUILD_VERSIONS)
    assert forced() == set()
    assert forced("trades", "--force") == trade_layers
    assert forced("--force", "trades") == trade_layers
    assert forced("markets", "--force") == {"markets"}


@pytest.mark.unit
def test_account_events_passes_last(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """`process account-events --last` passes the month-end on."""
    seen: list[Any] = []
    monkeypatch.setattr(
        cli, "process_account_events", lambda p, last: seen.append(last) or tmp_path / "out"
    )
    args = ("--data-dir", str(tmp_path), "process", "account-events", "--last", "2025-12-31")
    assert invoke(*args).exit_code == 0
    assert seen == [date(2025, 12, 31)]


@pytest.mark.unit
@pytest.mark.parametrize("command", [("process", "account-events"), ("classify",), ("run",)])
def test_last_must_be_a_month_end(
    command: tuple[str, ...], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every command with `--last` takes a month-end and refuses any other day before a stage
    runs."""
    monkeypatch.setenv("GRAPH_API_KEY", "k" * 32)
    calls = fake_stages(monkeypatch, tmp_path)
    args = ("--data-dir", str(tmp_path), *command, "--last")
    result = invoke(*args, "2025-12-30")
    assert result.exit_code == 2
    assert "not a month-end" in result.output
    assert calls == []
    assert invoke(*args, "2025-12-31").exit_code == 0
    assert calls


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


@pytest.mark.unit
def test_load_env_keeps_variables_already_set(
    no_env_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """.env fills unset variables, strips quotes, and skips comments and empty values."""
    monkeypatch.setenv("PMSKILLS_TEST_B", "from the shell")
    for name in ("PMSKILLS_TEST_A", "PMSKILLS_TEST_EMPTY"):
        monkeypatch.delenv(name, raising=False)
    no_env_file.write_text(
        "# a comment\nPMSKILLS_TEST_A='one'\nPMSKILLS_TEST_B=two\nPMSKILLS_TEST_EMPTY=\n"
    )
    cli.load_env(no_env_file)
    assert os.environ["PMSKILLS_TEST_A"] == "one"
    assert os.environ["PMSKILLS_TEST_B"] == "from the shell"
    assert "PMSKILLS_TEST_EMPTY" not in os.environ
    monkeypatch.delenv("PMSKILLS_TEST_A")


@pytest.mark.unit
def test_save_key_replaces_the_key_and_restricts_the_file(no_env_file: Path) -> None:
    """Saving keeps the other lines, replaces an old key, and leaves the file at mode 600."""
    no_env_file.write_text("OTHER=1\nGRAPH_API_KEY=old\n")
    no_env_file.chmod(0o644)
    cli.save_key(no_env_file, "new")
    assert no_env_file.read_text() == "OTHER=1\nGRAPH_API_KEY=new\n"
    assert no_env_file.stat().st_mode & 0o777 == 0o600


@pytest.mark.unit
def test_prompted_key_is_checked_saved_and_used(
    tmp_path: Path, no_env_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On a terminal without a key, the key typed in is checked, saved to .env on yes, and sent
    with the download; it is never echoed."""
    monkeypatch.delenv("GRAPH_API_KEY", raising=False)
    monkeypatch.setattr(cli, "interactive", lambda: True)
    checked: list[str] = []
    monkeypatch.setattr(
        cli.trades, "check_key", lambda s, url: checked.append(s.headers["Authorization"])
    )
    sent: list[str] = []
    monkeypatch.setattr(
        cli.trades,
        "download_trades",
        lambda p, s, *a, **k: sent.append(s.headers["Authorization"]) or [],
    )
    result = runner.invoke(
        cli.app, ["--data-dir", str(tmp_path), "download", "trades"], input="s3cret\ny\n"
    )
    assert result.exit_code == 0, result.output
    assert checked == sent == ["Bearer s3cret"]
    assert no_env_file.read_text() == "GRAPH_API_KEY=s3cret\n"
    assert "s3cret" not in result.output


@pytest.mark.unit
def test_refused_key_stops_with_one_line(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A key the gateway refuses ends the command with status 1 and the reason, no traceback."""
    monkeypatch.setenv("GRAPH_API_KEY", "k" * 32)

    def refuse(*a: Any, **k: Any) -> None:
        """Fail as the gateway does on a refused key."""
        raise cli.trades.FatalError("the gateway refused the key: HTTP 401: invalid api key")

    monkeypatch.setattr(cli.trades, "download_trades", refuse)
    result = invoke("--data-dir", str(tmp_path), "download", "trades")
    assert result.exit_code == 1
    assert "refused the key: HTTP 401" in result.output
    assert "Traceback" not in result.output


@pytest.mark.unit
def test_connect_checks_a_key_that_is_set(monkeypatch: pytest.MonkeyPatch) -> None:
    """With a key set, `connect` checks it with one query and changes nothing."""
    monkeypatch.setenv("GRAPH_API_KEY", "k" * 32)
    checked: list[str] = []
    monkeypatch.setattr(
        cli.trades, "check_key", lambda s, url: checked.append(s.headers["Authorization"])
    )
    result = invoke("connect")
    assert result.exit_code == 0, result.output
    assert checked == ["Bearer " + "k" * 32]
    assert "key accepted" in result.output


@pytest.mark.unit
def test_connect_asks_checks_and_saves(no_env_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Without a key, `connect` asks for it on a terminal and saves it once accepted, without a
    second question; off a terminal it is a usage error."""
    monkeypatch.delenv("GRAPH_API_KEY", raising=False)
    monkeypatch.setattr(cli.trades, "check_key", lambda s, url: None)
    assert invoke("connect").exit_code == 2
    monkeypatch.setattr(cli, "interactive", lambda: True)
    result = runner.invoke(cli.app, ["connect"], input="s3cret\n")
    assert result.exit_code == 0, result.output
    assert no_env_file.read_text() == "GRAPH_API_KEY=s3cret\n"
    assert "s3cret" not in result.output


@pytest.mark.unit
def test_connect_refuses_a_bad_key(no_env_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A key the gateway refuses is not saved, and `connect` exits with status 1."""
    monkeypatch.delenv("GRAPH_API_KEY", raising=False)
    monkeypatch.setattr(cli, "interactive", lambda: True)

    def refuse(s: Any, url: str) -> None:
        """Fail as the gateway does on a refused key."""
        raise cli.trades.FatalError("the gateway refused the key: HTTP 401")

    monkeypatch.setattr(cli.trades, "check_key", refuse)
    result = runner.invoke(cli.app, ["connect"], input="bad\n")
    assert result.exit_code == 1
    assert "refused the key" in result.output
    assert not no_env_file.exists()


@pytest.mark.unit
def test_connect_reset_removes_only_the_key(
    no_env_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`connect --reset` removes the saved key and keeps the other lines; it warns when the shell
    still sets a different key, and says so when nothing was saved."""
    no_env_file.write_text("OTHER=1\nGRAPH_API_KEY=saved\n")
    monkeypatch.setenv("OTHER", "1")  # .env is loaded at startup; restored after the test
    monkeypatch.setenv("GRAPH_API_KEY", "from the shell")
    result = invoke("connect", "--reset")
    assert result.exit_code == 0, result.output
    assert no_env_file.read_text() == "OTHER=1\n"
    assert "key removed" in result.output and "unset GRAPH_API_KEY" in result.output
    monkeypatch.delenv("GRAPH_API_KEY")
    result = invoke("connect", "--reset")
    assert "no key saved" in result.output and "unset" not in result.output


@pytest.mark.unit
def test_status_judges_the_trade_table_month_by_month(tmp_path: Path) -> None:
    """A trade-table month is stale only against the files its build reads (its converted days)
    and the market table, not against another month's newer files."""
    paths = DataPaths(tmp_path)
    paths.interim_trades_dir.mkdir(parents=True)
    pl.DataFrame({"x": [1]}).write_parquet(paths.interim_markets_file)
    stamps = {paths.interim_markets_file: 100}
    for month, raw_t, out_t in (("2024-01", 100, 200), ("2024-02", 300, 400)):
        raw = paths.raw_trades_dir / month / f"trades_{month}-01.jsonl.gz"
        raw.parent.mkdir(parents=True)
        raw.write_bytes(b"x")
        day = paths.exchange_v1_day_file(raw)
        day.parent.mkdir(parents=True)
        pl.DataFrame({"x": [1]}).write_parquet(day)
        out = paths.interim_trades_dir / f"{month}.parquet"
        pl.DataFrame({"x": [1]}).write_parquet(out)
        stamps |= {raw: raw_t, day: raw_t, out: out_t}
    for f, t in stamps.items():
        os.utime(f, (t, t))

    def trades_row() -> str:
        result = runner.invoke(
            cli.app, ["--data-dir", str(tmp_path), "status"], env={"COLUMNS": "120"}
        )
        return next(
            line for line in result.output.splitlines() if line.startswith("interim/trades ")
        )

    assert "ok" in trades_row()
    os.utime(
        paths.exchange_v1_day_file(paths.raw_trades_dir / "2024-02" / "trades_2024-02-01.jsonl.gz"),
        (500, 500),
    )
    assert "stale" in trades_row()


@pytest.mark.unit
def test_converted_state_judges_each_file_against_its_raw_file(tmp_path: Path) -> None:
    """A converted folder is ok while every converted file is newer than its own raw file, even
    when an older converted file predates a newer raw file of another pair."""
    old_raw, old_out, new_raw, new_out = (tmp_path / n for n in ("r1", "c1", "r2", "c2"))
    for f, t in ((old_raw, 100), (old_out, 200), (new_raw, 300), (new_out, 400)):
        f.touch()
        os.utime(f, (t, t))
    assert "ok" in cli.converted_state([(old_raw, old_out), (new_raw, new_out)])
    os.utime(new_raw, (500, 500))
    assert "stale" in cli.converted_state([(old_raw, old_out), (new_raw, new_out)])
    assert "missing" in cli.converted_state([(tmp_path / "r3", tmp_path / "c3")])


@pytest.mark.unit
def test_status_reads_unit_rows_from_manifests_and_flags_old_versions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Node downloads count rows from their manifests, converted folders show none, and a table
    built by another code version is stale, as are the tables built from it."""
    monkeypatch.delenv("GRAPH_API_KEY", raising=False)
    paths = DataPaths(tmp_path)
    for month, logs in (("2026-05", 7), ("2026-06", 5)):
        folder = paths.raw_trades_exchange_v2_dir / month
        folder.mkdir(parents=True)
        (folder / "_manifest.jsonl").write_text(
            json.dumps({"first": 1, "last": 2, "status": "ok", "logs": logs}) + "\n"
        )
        pl.DataFrame({"x": [1]}).write_parquet(folder / unit_name(1, 2))
        converted = paths.interim_trades_exchange_v2_dir / month / unit_name(1, 2)
        converted.parent.mkdir(parents=True)
        pl.DataFrame({"x": [1, 2, 3]}).write_parquet(converted)
    paths.raw_markets_dir.mkdir(parents=True)
    pl.DataFrame({"x": [1]}).write_parquet(paths.interim_markets_file)
    paths.interim_trades_dir.mkdir()
    later = time.time() + 60
    for month in ("2026-05", "2026-06"):
        pl.DataFrame({"x": [1]}).write_parquet(paths.interim_trades_dir / f"{month}.parquet")
        os.utime(paths.interim_trades_dir / f"{month}.parquet", (later, later))
    status = runner.invoke(cli.app, ["--data-dir", str(tmp_path), "status"], env={"COLUMNS": "200"})
    assert "interim/trades " in status.output and status.output.count("stale") == 0, status.output
    monkeypatch.setitem(BUILD_VERSIONS, "markets", 2)
    result = runner.invoke(cli.app, ["--data-dir", str(tmp_path), "status"], env={"COLUMNS": "200"})
    assert result.exit_code == 0, result.output
    lines = {line.split()[0]: line.split() for line in result.output.splitlines() if line.strip()}
    assert "12" in lines["raw/trades_exchange_v2"]
    assert (
        "3" not in lines["interim/trades_exchange_v2"]
        and lines["interim/trades_exchange_v2"][-1] == "ok"
    )
    assert lines["interim/markets"][-1] == "stale"
    assert lines["interim/trades"][-1] == "stale"
    paths.interim_markets_file.unlink()
    result = runner.invoke(cli.app, ["--data-dir", str(tmp_path), "status"], env={"COLUMNS": "200"})
    lines = {line.split()[0]: line.split() for line in result.output.splitlines() if line.strip()}
    assert lines["interim/markets"][-1] == "missing"
    assert lines["interim/trades"][-1] == "stale"
    monkeypatch.setitem(BUILD_VERSIONS, "trades", 2)
    assert "stale" in cli.trade_table_state(DataPaths(tmp_path / "empty"), [tmp_path], math.inf)
