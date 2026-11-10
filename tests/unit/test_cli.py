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
from pmskills.download.logs import unit_name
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
def test_download_steps_are_the_stage_names_the_downloads_use(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The task list of `download all-data` has the name of every stage it runs, so no row stays
    pending."""
    names: list[str] = []
    real = cli.ui.stage

    def spy(name: str, *a: Any, **k: Any) -> Any:
        """Record the stage name, then start the stage."""
        names.append(name)
        return real(name, *a, **k)

    monkeypatch.setattr(cli.ui, "stage", spy)
    monkeypatch.setattr(cli, "download_markets", lambda *a, **k: {})
    monkeypatch.setattr(cli, "fetch_months", lambda *a, **k: [])
    result = invoke("--data-dir", str(tmp_path), "download", "all-data")
    assert result.exit_code == 0, result.output
    assert names == cli.DOWNLOAD_STEPS


@pytest.mark.unit
def test_download_markets_passes_connections(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`--connections` sets the session pool and the threads of the downloader."""
    seen: dict[str, Any] = {}
    monkeypatch.setattr(cli, "download_markets", lambda *a, **k: seen.update(k) or {})
    result = invoke("--data-dir", str(tmp_path), "download", "markets", "--connections", "7")
    assert result.exit_code == 0, result.output
    assert seen["connections"] == 7


@pytest.mark.unit
def test_download_all_data_runs_the_four_downloads_in_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`download all-data` runs markets, trades-v1, fee-refunds and trades-v2, and passes the node
    URL, `--workers`, `--connections` and `--last-month` on."""
    calls: list[tuple[str, Any]] = []

    def fake_markets(paths: Any, session: Any, now: Any, **kw: Any) -> dict[str, Path]:
        """Record the markets call."""
        calls.append(("markets", kw["connections"]))
        return {}

    def fake_months(
        rpc: str, folder: Path, first: Any, unit: int, workers: int, cb: Any, **kw: Any
    ) -> list[Path]:
        """Record a node download: its folder, URL, workers and last month."""
        calls.append((folder.name, (rpc, workers, kw.get("last_month"))))
        return []

    monkeypatch.setattr(cli, "download_markets", fake_markets)
    monkeypatch.setattr(cli, "fetch_months", fake_months)
    result = invoke(
        "--data-dir", str(tmp_path), "download", "all-data", "--rpc", "http://n", "--workers", "3",
        "--connections", "5", "--last-month", "2023-02-15",
    )  # fmt: skip
    assert result.exit_code == 0, result.output
    last = date(2023, 2, 1)
    assert calls == [
        ("trades_v1", ("http://n", 3, last)),
        ("fee_refunds", ("http://n", 3, last)),
        ("trades_v2", ("http://n", 3, None)),
        ("markets", 5),
    ]


@pytest.mark.unit
@pytest.mark.parametrize(
    ("command", "folder", "first", "options"),
    [
        ("trades-v1", "trades_v1", date(2023, 1, 1),
         {"source": "order_filled_v1", "last_month": date(2026, 4, 1)}),
        ("trades-v2", "trades_v2", date(2026, 4, 1), {}),
    ],
)  # fmt: skip
def test_download_trades_passes_rpc_and_workers(
    command: str,
    folder: str,
    first: date,
    options: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`download trades-v1` fetches exchange V1 OrderFilled logs into raw/trades_v1/ from 2023-01
    to the cutover month, `trades-v2` exchange V2 ones into raw/trades_v2/ from the cutover month
    on, from the given node with the given workers."""
    seen: list[Any] = []

    def fake(url: str, raw: Path, first: date, unit: int, workers: int, on_unit: Any,
             **kw: Any) -> list[Path]:  # fmt: skip
        """Record the arguments and report one unit; fetch nothing."""
        seen.extend([url, raw, first, workers, kw])
        on_unit({"last": 100})
        return []

    monkeypatch.setattr(cli, "fetch_months", fake)
    result = invoke(
        "--data-dir", str(tmp_path), "download", command, "--rpc", "http://node:8545",
        "--workers", "4",
    )  # fmt: skip
    assert result.exit_code == 0, result.output
    assert seen == ["http://node:8545", tmp_path / "raw" / folder, first, 4, options]


@pytest.mark.unit
def test_download_fee_refunds_covers_the_exchange_v1_months(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`download fee-refunds` fetches FeeRefunded logs into raw/fee_refunds/ for the months of
    exchange V1 fills, 2023-01 to the cutover month or the month of `--last-month`."""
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
    seen.clear()
    args = ("--data-dir", str(tmp_path), "download", "fee-refunds", "--last-month", "2023-01-31")
    assert invoke(*args).exit_code == 0
    assert seen[-1] == date(2023, 1, 1)


def fake_stages(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> list[str]:
    """Replace every stage by one that records its name; return the list of names."""
    calls: list[str] = []
    out = tmp_path / "out.parquet"

    def stage(name: str, result: Any) -> Any:
        """A stage that records `name` and returns `result`."""
        return lambda *a, **k: calls.append(name) or result

    monkeypatch.setattr(cli, "download_markets", stage("download markets", {}))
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

    trade_layers = {"trades_v1", "trades_v2", "trades"}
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
    """`run` downloads the markets, processes and classifies in pipeline order, then prints the
    summary."""
    calls = fake_stages(monkeypatch, tmp_path)
    result = invoke("--data-dir", str(tmp_path), "run")
    assert result.exit_code == 0, result.output
    assert calls == [
        "download markets",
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


@pytest.mark.unit
def test_status_judges_the_trade_table_month_by_month(tmp_path: Path) -> None:
    """A trade-table month is stale only against the files its build reads (its converted units)
    and the market table, not against another month's newer files."""
    paths = DataPaths(tmp_path)
    paths.interim_trades_dir.mkdir(parents=True)
    pl.DataFrame({"x": [1]}).write_parquet(paths.interim_markets_file)
    stamps = {paths.interim_markets_file: 100}
    for month, raw_t, out_t in (("2024-01", 100, 200), ("2024-02", 300, 400)):
        raw = paths.raw_trades_v1_dir / month / unit_name(1, 2)
        raw.parent.mkdir(parents=True)
        pl.DataFrame({"x": [1]}).write_parquet(raw)
        unit = paths.unit_file(raw)
        unit.parent.mkdir(parents=True)
        pl.DataFrame({"x": [1]}).write_parquet(unit)
        out = paths.interim_trades_dir / f"{month}.parquet"
        pl.DataFrame({"x": [1]}).write_parquet(out)
        stamps |= {raw: raw_t, unit: raw_t, out: out_t}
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
    os.utime(paths.unit_file(paths.raw_trades_v1_dir / "2024-02" / unit_name(1, 2)), (500, 500))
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
    paths = DataPaths(tmp_path)
    for month, logs in (("2026-05", 7), ("2026-06", 5)):
        folder = paths.raw_trades_v2_dir / month
        folder.mkdir(parents=True)
        (folder / "_manifest.jsonl").write_text(
            json.dumps({"first": 1, "last": 2, "status": "ok", "logs": logs}) + "\n"
        )
        pl.DataFrame({"x": [1]}).write_parquet(folder / unit_name(1, 2))
        converted = paths.interim_trades_v2_dir / month / unit_name(1, 2)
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
    assert "12" in lines["raw/trades_v2"]
    assert "3" not in lines["interim/trades_v2"] and lines["interim/trades_v2"][-1] == "ok"
    assert lines["interim/markets"][-1] == "stale"
    assert lines["interim/trades"][-1] == "stale"
    paths.interim_markets_file.unlink()
    result = runner.invoke(cli.app, ["--data-dir", str(tmp_path), "status"], env={"COLUMNS": "200"})
    lines = {line.split()[0]: line.split() for line in result.output.splitlines() if line.strip()}
    assert lines["interim/markets"][-1] == "missing"
    assert lines["interim/trades"][-1] == "stale"
    monkeypatch.setitem(BUILD_VERSIONS, "trades", 2)
    assert "stale" in cli.trade_table_state(DataPaths(tmp_path / "empty"), [tmp_path], math.inf)


@pytest.mark.unit
def test_validate_exits_1_on_a_failed_check_and_status_shows_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`validate` exits 0 when every check passes and 1 when one fails, unless accepted; `status`
    shows the last run, and that it is stale once a classification file is added."""
    from pmskills.validate.core import Check, Outcome

    ok = [True]
    check = Check("t.one", "error", lambda p: {"all": []}, lambda p, s: Outcome(ok[0], "detail"))
    monkeypatch.setattr(cli, "CHECKS", [check])
    base = ["--data-dir", str(tmp_path)]
    env = {"COLUMNS": "120"}
    assert "never run" in runner.invoke(cli.app, [*base, "status"], env=env).output
    assert runner.invoke(cli.app, [*base, "validate"], env=env).exit_code == 0
    assert "validation: PASS" in runner.invoke(cli.app, [*base, "status"], env=env).output
    ok[0] = False  # the check's code changed: --all, as its source is the test's
    result = runner.invoke(cli.app, [*base, "validate", "--all"], env=env)
    assert result.exit_code == 1 and "FAIL t.one all: detail" in result.output
    assert runner.invoke(cli.app, [*base, "validate", "--accept", "t.one"], env=env).exit_code == 0
    (tmp_path / "processed").mkdir(exist_ok=True)
    pl.DataFrame({"a": [1]}).write_parquet(
        tmp_path / "processed" / "classification_2024-01-31.parquet"
    )
    assert "stale" in runner.invoke(cli.app, [*base, "status"], env=env).output


@pytest.mark.unit
def test_validate_deep_runs_month_by_month_and_status_shows_what_lacks_a_pass(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`validate --deep` runs the deep checks one month at a time, each month a report, and exits
    1 when a month fails; `status` names the months without a deep PASS; `--month` needs `--deep`
    and a month with a raw folder."""
    pytest.importorskip("Crypto")  # --deep refuses to run without the deep extra
    from pmskills.validate import core, deep
    from pmskills.validate.core import Check, Outcome
    from tests.unit.test_validate_raw import month

    paths = DataPaths(tmp_path)
    base, env = ["--data-dir", str(tmp_path)], {"COLUMNS": "200"}
    assert "deep checks: none, no raw month folders" in invoke_status(base, env)
    month(paths, "trades_v1", "2024-01", 100)
    month(paths, "trades_v1", "2024-02", 120)
    bad = {"trades_v1/2024-02"}
    checks = [
        Check(c.id, c.severity, c.scopes, lambda p, s: Outcome(s not in bad, "x"))
        for c in deep.DEEP_CHECKS
    ]
    monkeypatch.setattr(cli, "DEEP_CHECKS", checks)
    monkeypatch.setattr(deep, "DEEP_CHECKS", checks)
    monkeypatch.setattr(core, "source_hash", lambda fn: "deep checks")
    assert "2 of 2 raw months lack a PASS" in invoke_status(base, env)
    result = runner.invoke(cli.app, [*base, "validate", "--deep"], env=env)
    assert result.exit_code == 1 and "FAIL months 2024-02" in result.output
    assert len(list(paths.validation_dir.glob("2*.json"))) == 2
    assert not (paths.validation_dir / "latest.json").exists()
    assert "1 of 2 raw months lack a PASS" in invoke_status(base, env)
    bad.clear()
    args = [*base, "validate", "--deep", "--month", "2024-02"]
    assert runner.invoke(cli.app, args, env=env).exit_code == 0
    assert "deep checks: PASS on all 2" in invoke_status(base, env)
    assert runner.invoke(cli.app, [*base, "validate", "--month", "2024-02"]).exit_code == 2
    unknown = [*base, "validate", "--deep", "--month", "2024-03"]
    assert runner.invoke(cli.app, unknown).exit_code == 2


def invoke_status(base: list[str], env: dict[str, str]) -> str:
    """The output of `status`."""
    return runner.invoke(cli.app, [*base, "status"], env=env).output


@pytest.mark.unit
def test_publish_refused_exits_1(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A refused publication exits 1 and says why; the hub client is never asked for a token here."""
    from pmskills import publish as pub

    def refuse(*args: Any, **kwargs: Any) -> list[str]:
        """Refuse, as a failed validation does."""
        raise pub.PublishError("the last validation is not a PASS")

    monkeypatch.setattr(pub, "publish", refuse)
    result = runner.invoke(cli.app, ["--data-dir", str(tmp_path), "publish"])
    assert result.exit_code == 1
    assert "not a PASS" in result.output
