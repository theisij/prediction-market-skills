"""Tests of the raw download checks: units against their manifest, the logs, the months."""

import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from pmskills.download.logs import RAW_SCHEMA, sha256, unit_name
from pmskills.paths import DataPaths
from pmskills.validate import raw
from tests.unit.test_process_trades import ALICE, BOB, CTF_V1, v1_log


def unit(folder: Path, first: int, last: int, logs: list[dict[str, Any]]) -> Path:
    """A unit as `fetch_range` writes it: its file, its manifest record with rows and SHA-256, and
    the folder's _range.json widened to it."""
    folder.mkdir(parents=True, exist_ok=True)
    f = folder / unit_name(first, last)
    pl.DataFrame(logs, schema=RAW_SCHEMA).write_parquet(f)
    rec = {
        "first": first,
        "last": last,
        "status": "ok",
        "logs": len(logs),
        "sha256": sha256(str(f)),
    }
    with open(folder / "_manifest.jsonl", "a") as m:
        m.write(json.dumps(rec) + "\n")
    rng = folder / "_range.json"
    r = json.loads(rng.read_text()) if rng.exists() else {"first": first, "last": last}
    r = {"first": min(r["first"], first), "last": max(r["last"], last), "unit": last - first + 1}
    rng.write_text(json.dumps(r))
    return f


def log_at(block: int, index: int = 0) -> dict[str, Any]:
    """An exchange V1 fill in block `block` with log index `index` and a well-formed transaction
    hash."""
    lg = v1_log(block, ALICE, BOB, 0, 11, 1_000_000, 2_000_000)
    return lg | {"transactionHash": f"0x{block:064x}", "logIndex": hex(index)}


def month(paths: DataPaths, layer: str, name: str, first: int) -> Path:
    """A month folder of two 10-block units from block `first`, one log per unit."""
    d = paths.raw_dir / layer / name
    unit(d, first, first + 9, [log_at(first)])
    unit(d, first + 10, first + 19, [log_at(first + 10)])
    return d


@pytest.mark.unit
def test_units_match_their_manifest(tmp_path: Path) -> None:
    """A month as downloaded passes; a changed file, a missing unit and a file off the grid fail."""
    paths = DataPaths(tmp_path)
    d = month(paths, "trades_v1", "2024-01", 100)
    assert raw.check_units(paths, "trades_v1/2024-01").ok
    pl.DataFrame([log_at(100), log_at(101)], schema=RAW_SCHEMA).write_parquet(
        d / unit_name(100, 109)
    )
    (d / unit_name(110, 119)).unlink()
    pl.DataFrame([], schema=RAW_SCHEMA).write_parquet(d / unit_name(120, 129))
    out = raw.check_units(paths, "trades_v1/2024-01")
    assert not out.ok
    assert out.observed["missing"] == 1 and out.observed["off_grid"] == 1
    assert out.observed["mismatched"] == 1
    assert any("2 rows, the manifest says 1" in e for e in out.examples)


@pytest.mark.unit
def test_parquet_rows_reads_each_files_footer(tmp_path: Path) -> None:
    """Each file's rows come back under its path, in a folder whose name has a quote too."""
    d = tmp_path / "it's"
    d.mkdir()
    files = [d / f"{n}.parquet" for n in range(3)]
    for n, f in enumerate(files):
        pl.DataFrame({"x": range(5 * n)}).write_parquet(f)
    assert raw.parquet_rows(files) == {f: 5 * n for n, f in enumerate(files)}
    assert raw.parquet_rows([]) == {}


@pytest.mark.unit
def test_logs_break_no_rule(tmp_path: Path) -> None:
    """Well-formed logs pass; a repeated log, a log outside its unit and a log of another
    contract are each counted."""
    paths = DataPaths(tmp_path)
    d = month(paths, "trades_v1", "2024-01", 100)
    assert raw.check_logs(paths, "trades_v1/2024-01").ok
    bad = [log_at(110), log_at(110), log_at(200, 1), log_at(111, 2) | {"address": "0x" + "ab" * 20}]
    pl.DataFrame(bad, schema=RAW_SCHEMA).write_parquet(d / unit_name(110, 119))
    out = raw.check_logs(paths, "trades_v1/2024-01")
    assert not out.ok
    assert out.observed["duplicates"] == 1
    assert out.observed["outside_unit"] == 1
    assert out.observed["wrong_contract"] == 1
    assert out.observed["wrong_event"] == 0
    assert CTF_V1 in raw.LAYERS["trades_v1"][1]


@pytest.mark.unit
def test_a_null_field_breaks_its_rules(tmp_path: Path) -> None:
    """A log the node returned without its contract, data or transaction hash fails, as the
    rules would otherwise not count it."""
    paths = DataPaths(tmp_path)
    d = month(paths, "trades_v1", "2024-01", 100)
    bad = [log_at(110) | {"address": None, "data": None, "transactionHash": None}]
    pl.DataFrame(bad, schema=RAW_SCHEMA).write_parquet(d / unit_name(110, 119))
    out = raw.check_logs(paths, "trades_v1/2024-01")
    assert not out.ok
    assert (
        out.observed["wrong_contract"],
        out.observed["wrong_data"],
        out.observed["malformed"],
    ) == (1, 1, 1)


def clock(monkeypatch: pytest.MonkeyPatch, now: datetime) -> None:
    """Freeze the checks' clock at `now`."""

    class Frozen(datetime):
        """`datetime` whose `now` is `now`."""

        @classmethod
        def now(cls, tz: object = None) -> datetime:  # type: ignore[override]
            """The frozen time."""
            return now

    monkeypatch.setattr(raw, "datetime", Frozen)


@pytest.fixture
def window(monkeypatch: pytest.MonkeyPatch) -> None:
    """A sample of three months: exchange V1 fills and fee refunds in 2024-01 and 2024-02,
    exchange V2 fills from 2024-02 to the current month, 2024-03."""
    clock(monkeypatch, datetime(2024, 3, 2, 12, tzinfo=UTC))
    monkeypatch.setattr(raw, "SAMPLE_START", date(2024, 1, 1))
    monkeypatch.setattr(raw, "TRADES_V1_LAST_DAY", date(2024, 2, 10))
    monkeypatch.setattr(raw, "TRADES_V2_FIRST_MONTH", date(2024, 2, 1))


def months(paths: DataPaths) -> None:
    """Every month of the `window` sample, each starting where the last ended."""
    for layer in ("trades_v1", "fee_refunds"):
        month(paths, layer, "2024-01", 100)
        month(paths, layer, "2024-02", 120)
    month(paths, "trades_v2", "2024-02", 120)
    month(paths, "trades_v2", "2024-03", 140)


@pytest.mark.usefixtures("window")
@pytest.mark.unit
def test_months_are_complete_and_contiguous(tmp_path: Path) -> None:
    """Contiguous months in every layer pass; a gap, a missing month and two layers on different
    blocks fail."""
    paths = DataPaths(tmp_path)
    months(paths)
    assert raw.check_months(paths, "all").ok
    scope, inputs = next(iter(raw.range_scopes(paths).items()))
    assert scope == "to 2024-03" and paths.raw_dir / "trades_v2" / "2024-03" in inputs
    rng = paths.raw_dir / "trades_v2" / "2024-03" / "_range.json"
    rng.write_text(json.dumps({"first": 141, "last": 159, "unit": 10}))
    out = raw.check_months(paths, "all")
    assert not out.ok and "2024-03 starts at 141" in out.examples[0]
    month(paths, "trades_v2", "2024-03", 140)
    rng.write_text(json.dumps({"first": 140, "last": 159, "unit": 10}))
    for f in (paths.raw_dir / "fee_refunds" / "2024-01").iterdir():
        f.unlink()
    (paths.raw_dir / "fee_refunds" / "2024-01").rmdir()
    v2_feb = paths.raw_dir / "trades_v2" / "2024-02" / "_range.json"
    v2_feb.write_text(json.dumps({"first": 120, "last": 129, "unit": 10}))
    examples = raw.check_months(paths, "all").examples
    assert "fee_refunds: no month 2024-01" in examples
    assert any(e.startswith("2024-02: the layers cover different blocks") for e in examples)


@pytest.mark.usefixtures("window")
@pytest.mark.unit
def test_a_new_month_folder_passes_on_its_first_day(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On 2024-04-01 the download may already hold April's first unit: that folder is allowed,
    though not yet required; a folder of a later month still fails."""
    paths = DataPaths(tmp_path)
    months(paths)
    clock(monkeypatch, datetime(2024, 4, 1, 0, 30, tzinfo=UTC))
    month(paths, "trades_v2", "2024-04", 160)
    assert raw.check_months(paths, "all").ok
    month(paths, "trades_v2", "2024-05", 180)
    out = raw.check_months(paths, "all")
    assert not out.ok and "trades_v2: month 2024-05 is outside its months" in out.examples


@pytest.mark.usefixtures("window")
@pytest.mark.unit
def test_a_download_that_stopped_fails(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Once the current month is 2024-04, exchange V2 fills that end in 2024-03 fail, and every
    month folder is a scope of the unit and log checks."""
    paths = DataPaths(tmp_path)
    months(paths)
    assert len(raw.month_scopes(paths)) == 6
    clock(monkeypatch, datetime(2024, 4, 2, tzinfo=UTC))
    assert "trades_v2: no month 2024-04" in raw.check_months(paths, "all").examples
