"""Tests for pmskills.paths."""

import dataclasses
import math
import os
from datetime import date
from pathlib import Path

import duckdb
import pytest

from pmskills.config import BUILD_VERSIONS
from pmskills.paths import (
    DataPaths,
    default_data_dir,
    fs_now,
    is_current,
    rebuilt_since,
    sql_path,
    start_rebuild,
)


@pytest.mark.unit
def test_folders_are_distinct_and_under_base_dir(tmp_path: Path) -> None:
    """Each stage writes to its own folder under the base directory."""
    paths = DataPaths(tmp_path)
    folders = [paths.raw_dir, paths.interim_dir, paths.processed_dir]
    assert all(f.parent == tmp_path for f in folders)
    assert len(set(folders)) == 3


@pytest.mark.unit
def test_interim_markets_file_is_under_interim(tmp_path: Path) -> None:
    """The market table is written inside the interim folder."""
    paths = DataPaths(tmp_path)
    assert paths.interim_markets_file.parent == paths.interim_dir


@pytest.mark.unit
def test_is_frozen(tmp_path: Path) -> None:
    """The base directory cannot be changed after construction."""
    paths = DataPaths(tmp_path)
    with pytest.raises(dataclasses.FrozenInstanceError):
        paths.base_dir = tmp_path / "other"  # type: ignore[misc]


@pytest.mark.unit
def test_raw_markets_dir_is_under_raw(tmp_path: Path) -> None:
    """The Gamma download writes inside the raw folder."""
    paths = DataPaths(tmp_path)
    assert paths.raw_markets_dir.parent == paths.raw_dir


@pytest.mark.unit
def test_raw_trades_dirs_are_under_raw(tmp_path: Path) -> None:
    """The trades downloads write inside the raw folder."""
    paths = DataPaths(tmp_path)
    assert paths.raw_trades_v1_dir.parent == paths.raw_trades_v2_dir.parent == paths.raw_dir


@pytest.mark.unit
def test_interim_trades_dir_is_under_interim(tmp_path: Path) -> None:
    """The trade table is written inside the interim folder."""
    paths = DataPaths(tmp_path)
    assert paths.interim_trades_dir.parent == paths.interim_dir


@pytest.mark.unit
def test_converted_raw_files_mirror_their_raw_folders(tmp_path: Path) -> None:
    """A raw exchange V1 or V2 unit converts to the file of the same layer, month and name in
    interim."""
    paths = DataPaths(tmp_path)
    for raw, layer in [
        (paths.raw_trades_v1_dir, "trades_v1"),
        (paths.raw_trades_v2_dir, "trades_v2"),
    ]:
        unit = raw / "2026-04" / "0000000001_0000001000.parquet"
        assert paths.unit_file(unit) == (
            tmp_path / "interim" / layer / "2026-04" / "0000000001_0000001000.parquet"
        )
        assert paths.unit_file(unit).parent.parent == getattr(paths, f"interim_{layer}_dir")


@pytest.mark.unit
def test_interim_account_events_file_is_under_interim(tmp_path: Path) -> None:
    """The account-event table is written inside the interim folder."""
    paths = DataPaths(tmp_path)
    assert paths.interim_account_events_file.parent == paths.interim_dir


@pytest.mark.unit
def test_account_events_file(tmp_path: Path) -> None:
    """A sample's account-event table is named by its last month-end, inside the interim folder."""
    path = DataPaths(tmp_path).account_events_file(date(2025, 12, 31))
    assert path == tmp_path / "interim" / "account_events_2025-12-31.parquet"


@pytest.mark.unit
def test_sql_path_survives_quotes(tmp_path: Path) -> None:
    """A path with a quote in it reads back unchanged from DuckDB as a string literal."""
    path = tmp_path / "Theis's 'data'" / "trades.parquet"
    assert duckdb.sql(f"select {sql_path(path)}").fetchone() == (path.as_posix(),)


@pytest.mark.unit
def test_classification_file(tmp_path: Path) -> None:
    """The classification files are named by their month-end, inside the processed folder."""
    path = DataPaths(tmp_path).classification_file(date(2023, 1, 31))
    assert path == tmp_path / "processed" / "classification_2023-01-31.parquet"


@pytest.mark.unit
def test_is_current(tmp_path: Path) -> None:
    """An output is current when it exists and no input is newer."""
    out, a, b = tmp_path / "out", tmp_path / "a", tmp_path / "b"
    for f in (a, b):
        f.touch()
    assert not is_current(out, [a, b])
    out.touch()
    os.utime(out, (100, 100))
    os.utime(a, (100, 100))
    os.utime(b, (50, 50))
    assert is_current(out, [a, b])
    os.utime(b, (101, 101))
    assert not is_current(out, [a, b])
    assert is_current(out, [])
    assert not is_current(out, [a], since=101)
    assert not is_current(out, [a], since=100)  # same clock tick as the rebuild's start


@pytest.mark.unit
def test_rebuild_markers(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Version 1 without a marker needs no rebuild; a bumped version needs one from the moment it
    starts, which stays the cutoff for later runs, until `force` starts another."""
    paths = DataPaths(tmp_path)
    assert rebuilt_since(paths, "trades") == 0.0 == start_rebuild(paths, "trades")
    monkeypatch.setitem(BUILD_VERSIONS, "trades", 2)
    assert rebuilt_since(paths, "trades") == math.inf
    since = start_rebuild(paths, "trades")
    assert since == paths.version_file("trades").stat().st_mtime < math.inf
    assert fs_now(tmp_path) > since  # files written from now on are newer than the start
    assert paths.version_file("trades").read_text() == "2"
    os.utime(paths.version_file("trades"), (since - 10, since - 10))
    assert start_rebuild(paths, "trades") == since - 10
    assert start_rebuild(paths, "trades", force=True) > since - 10
    assert rebuilt_since(paths, "markets") == 0.0
    assert [f.name for f in paths.version_file("trades").parent.iterdir()] == ["trades"]


@pytest.mark.unit
def test_fs_now_is_the_file_clock(tmp_path: Path) -> None:
    """The time a file created now gets, leaving no file behind."""
    before = fs_now(tmp_path)
    (tmp_path / "f").touch()
    assert before <= (tmp_path / "f").stat().st_mtime <= fs_now(tmp_path)
    assert [f.name for f in tmp_path.iterdir()] == ["f"]


@pytest.mark.unit
def test_default_data_dir_is_the_checkouts_or_the_working_folders(tmp_path: Path) -> None:
    """From a checkout the default is the repo's data/; from an installed package (no pyproject.toml
    two levels up, as in site-packages) it is data/ in the working folder, not in the environment."""
    repo = tmp_path / "repo"
    (repo / "src" / "pmskills").mkdir(parents=True)
    (repo / "pyproject.toml").touch()
    assert default_data_dir(repo / "src/pmskills/paths.py", lambda: tmp_path) == repo / "data"
    site = tmp_path / "venv/lib/python3.12/site-packages/pmskills"
    site.mkdir(parents=True)
    assert (
        default_data_dir(site / "paths.py", lambda: tmp_path / "work") == tmp_path / "work" / "data"
    )
