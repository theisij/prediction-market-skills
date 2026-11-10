"""Bor's freezer, read directly. The node moves finalized blocks out of its database into the
freezer (`chaindata/ancient/chain` under its datadir, `config.POLYGON_FREEZER`), one table per
kind: headers, receipts, bodies and so on. Reading the files skips the RPC, which serves about 365
blocks a second; a process reads a block's headers and receipts from GPFS at thousands a second,
and any number of processes read at once.

A table (go-ethereum core/rawdb/freezer_table.go) is an index of 6-byte entries, each the file
number (uint16) and end offset (uint32, big endian) of an item, and data files of up to 2 GB holding
the items one after the other, snappy-compressed one by one (`.cdat`) or not (`.rdat`). Item i
ends at entry i + 1 and starts at entry i's offset, or at 0 when it opened a new file. The first
entry holds the tail's file and the number of items deleted before it, so item i is at entry
i - deleted. Item i of the headers and receipts tables is block i's RLP header and its receipts in
storage encoding (a list of [status, cumulativeGasUsed, logs], each log [address, topics, data]).
"""

import os
import struct
from pathlib import Path

ENTRY = 6


class Table:
    """One freezer table, opened read-only; items are read with pread, so a reader never blocks
    the node, which only appends."""

    def __init__(self, folder: Path, name: str, compressed: bool = True) -> None:
        """Open the index of table `name` in `folder`; data files open as they are read."""
        self.folder, self.name, self.compressed = folder, name, compressed
        self.index = os.open(folder / f"{name}.{'cidx' if compressed else 'ridx'}", os.O_RDONLY)
        _, self.deleted = struct.unpack(">HI", os.pread(self.index, ENTRY, 0))
        self.files: dict[int, int] = {}

    def items(self) -> int:
        """The number of items, deleted ones included: the next item to be frozen."""
        return self.deleted + os.fstat(self.index).st_size // ENTRY - 1

    def file(self, n: int) -> int:
        """The descriptor of data file n."""
        if n not in self.files:
            ext = "cdat" if self.compressed else "rdat"
            self.files[n] = os.open(self.folder / f"{self.name}.{n:04d}.{ext}", os.O_RDONLY)
        return self.files[n]

    def read(self, first: int, last: int) -> list[bytes]:
        """Items first..last, decompressed; one read per data file they span."""
        import cramjam

        if not self.deleted <= first <= last < self.items():
            raise IndexError(f"{self.name}: items {first}-{last} are not in the freezer")
        p = first - self.deleted
        buf = os.pread(self.index, (last - first + 2) * ENTRY, p * ENTRY)
        e = [struct.unpack_from(">HI", buf, i) for i in range(0, len(buf), ENTRY)]
        if p == 0:  # the first entry holds the tail, not an offset
            e[0] = (e[1][0], 0)
        out: list[bytes] = []
        i = 0
        while i < len(e) - 1:
            f, j = e[i + 1][0], i
            while j + 2 < len(e) and e[j + 2][0] == f:
                j += 1
            start = e[i][1] if e[i][0] == f else 0
            data = os.pread(self.file(f), e[j + 1][1] - start, start)
            for k in range(i, j + 1):
                item = data[(e[k][1] if e[k][0] == f else 0) - start : e[k + 1][1] - start]
                out.append(bytes(cramjam.snappy.decompress_raw(item)) if self.compressed else item)
            i = j + 1
        return out

    def close(self) -> None:
        """Close the index and data files."""
        for fd in [self.index, *self.files.values()]:
            os.close(fd)
        self.files = {}


def span(folder: Path) -> range:
    """The blocks whose headers and receipts are in the freezer at `folder`; empty when there is
    no freezer there."""
    if not (folder / "receipts.cidx").exists():
        return range(0)
    tables = [Table(folder, "headers"), Table(folder, "receipts")]
    out = range(max(t.deleted for t in tables), min(t.items() for t in tables))
    for t in tables:
        t.close()
    return out
