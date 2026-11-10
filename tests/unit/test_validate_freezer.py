"""Tests of the freezer reader on a table written as Bor writes one. They need the deep extra."""

import struct
from pathlib import Path

import pytest

from pmskills.validate import freezer

cramjam = pytest.importorskip("cramjam")


def write_table(folder: Path, name: str, first: int, items: list[bytes], per_file: int) -> None:
    """A compressed freezer table of `items` from item `first` (the ones before it deleted),
    `per_file` items a data file."""
    folder.mkdir(parents=True, exist_ok=True)
    entries, files = [struct.pack(">HI", 0, first)], {}
    for i, item in enumerate(items):
        data = files.setdefault(i // per_file, bytearray())
        data += cramjam.snappy.compress_raw(item)
        entries.append(struct.pack(">HI", i // per_file, len(data)))
    (folder / f"{name}.cidx").write_bytes(b"".join(entries))
    for f, data in files.items():
        (folder / f"{name}.{f:04d}.cdat").write_bytes(data)


@pytest.mark.unit
def test_items_are_read_across_files_and_after_a_deleted_tail(tmp_path: Path) -> None:
    """Items are read back from any first item, across data files, and from a table whose first
    items were deleted; items outside the table raise."""
    items = [bytes([i]) * (i * 37 % 200 + 1) for i in range(10)]
    write_table(tmp_path / "a", "receipts", 0, items, 3)
    t = freezer.Table(tmp_path / "a", "receipts")
    assert t.items() == 10 and t.read(0, 9) == items
    assert t.read(2, 4) == items[2:5] and t.read(3, 3) == items[3:4] and t.read(9, 9) == items[9:]
    write_table(tmp_path / "b", "receipts", 5, items, 4)
    t = freezer.Table(tmp_path / "b", "receipts")
    assert t.items() == 15 and t.read(5, 14) == items and t.read(8, 9) == items[3:5]
    for a, b in [(4, 6), (14, 15)]:
        with pytest.raises(IndexError):
            t.read(a, b)


@pytest.mark.unit
def test_span_is_the_blocks_both_tables_hold(tmp_path: Path) -> None:
    """The freezer's blocks are those of both its headers and its receipts; no freezer has none."""
    write_table(tmp_path, "headers", 3, [b"h"] * 9, 4)
    write_table(tmp_path, "receipts", 3, [b"r"] * 7, 4)
    assert freezer.span(tmp_path) == range(3, 10)
    assert freezer.span(tmp_path / "none") == range(0)
