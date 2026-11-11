"""Tests for pmskills.download.logs and rpc: adaptive eth_getLogs splitting, the filter of each
log source, the guards that keep units valid, the month grid and the manifests."""

import json
import os
from datetime import UTC, date, datetime
from pathlib import Path

import polars as pl
import pytest

from pmskills.contracts import (
    EXCHANGES_V1,
    EXCHANGES_V2,
    FEE_REFUNDED,
    FEE_REFUNDED_OLD,
    ORDER_FILLED_V1,
    ORDER_FILLED_V2,
)
from pmskills.download import logs as fetch
from pmskills.download.logs import (
    check_range,
    failed_units,
    fetch_months,
    get_logs,
    latest_status,
    month_range,
    next_month,
    off_grid,
    todo,
    unit_name,
    units,
    write_range,
)
from pmskills.download.rpc import RPC, RPCError


class FakeNode:
    """eth_getLogs that fails on ranges wider than `limit` blocks, one log per block."""

    def __init__(self, limit: int, head: int = 10**9, receipts: object = ()) -> None:
        self.limit, self.head, self.receipts = limit, head, receipts

    def call(self, method: str, params: list) -> object:
        if method == "eth_blockNumber":
            return hex(self.head)
        if method == "eth_getBlockReceipts":
            if isinstance(self.receipts, Exception):
                raise self.receipts
            return list(self.receipts) if self.receipts is not None else None
        a, b = int(params[0]["fromBlock"], 16), int(params[0]["toBlock"], 16)
        if b - a + 1 > self.limit:
            raise RuntimeError("response too large")
        return [{"blockNumber": hex(n)} for n in range(a, b + 1)]


@pytest.mark.unit
def test_get_logs_splits_until_ranges_fit() -> None:
    calls = [0]
    logs = get_logs(FakeNode(limit=3), 100, 119, calls)  # type: ignore[arg-type]
    assert [int(lg["blockNumber"], 16) for lg in logs] == list(range(100, 120))
    assert calls[0] > 1


@pytest.mark.unit
def test_get_logs_filter_per_source() -> None:
    """OrderFilled logs are asked of each version's exchanges only; FeeRefunded logs of any
    contract."""

    class Recorder:
        filters: list[dict] = []

        def call(self, method: str, params: list) -> list:
            self.filters.append(params[0])
            return []

    node = Recorder()
    get_logs(node, 1, 2, [0])  # type: ignore[arg-type]
    get_logs(node, 1, 2, [0], "fee_refunded")  # type: ignore[arg-type]
    get_logs(node, 1, 2, [0], "order_filled_v1")  # type: ignore[arg-type]
    assert node.filters[0] | {"fromBlock": 0} == {
        "fromBlock": 0, "toBlock": "0x2", "address": list(EXCHANGES_V2), "topics": [[ORDER_FILLED_V2]]
    }  # fmt: skip
    assert "address" not in node.filters[1]
    assert node.filters[1]["topics"] == [[FEE_REFUNDED, FEE_REFUNDED_OLD]]
    assert node.filters[2]["address"] == list(EXCHANGES_V1)
    assert node.filters[2]["topics"] == [[ORDER_FILLED_V1]]


@pytest.mark.unit
def test_check_range() -> None:
    assert check_range(FakeNode(1, head=500), 100, 500) is None  # type: ignore[arg-type]
    assert "past the node's head" in check_range(FakeNode(1, head=499), 100, 500)  # type: ignore[arg-type]
    assert "no receipts" in check_range(FakeNode(1, receipts=None), 100, 500)  # type: ignore[arg-type]
    err = RuntimeError("pruned")
    assert "no receipts" in check_range(FakeNode(1, receipts=err), 100, 500)  # type: ignore[arg-type]


@pytest.mark.unit
def test_units_and_off_grid() -> None:
    grid = units(10, 25, 5)
    assert grid == [(10, 14), (15, 19), (20, 24), (25, 25)]
    same = {unit_name(10, 14), unit_name(25, 25)}
    assert off_grid(same, grid) == []
    other_unit = {unit_name(10, 19)}  # a run with --unit 10 into the same folder
    assert off_grid(same | other_unit, grid) == [unit_name(10, 19)]


# Fake chain: block n at 2026-04-30 00:00 UTC + n hours, so May starts at block 24.
T0 = int(datetime(2026, 4, 30, tzinfo=UTC).timestamp())


class FakeChain:
    """Block headers of an hourly chain finalized up to `head`."""

    url = "fake"

    def __init__(self, head: int) -> None:
        self.head = head

    def call(self, method: str, params: list) -> object:
        n = self.head if params[0] == "finalized" else int(params[0], 16)
        assert n <= self.head, "asked for a block past the finalized one"
        return {"number": hex(n), "timestamp": hex(T0 + 3600 * n)}


@pytest.mark.unit
def test_month_range_whole_and_running_months() -> None:
    """A month the node has finished ends at its last block; the running month ends at the last
    whole unit below the finalized block, on the same grid; a month not yet started has no range."""
    chain = FakeChain(head=60)  # blocks 24-47 are May 1, 48-60 May 2
    assert month_range(chain, date(2026, 4, 1), unit=10) == (0, 23)  # type: ignore[arg-type]
    assert month_range(chain, date(2026, 5, 1), unit=10, lo=24) == (24, 53)  # type: ignore[arg-type]
    assert month_range(chain, date(2026, 5, 1), unit=40, lo=24) is None  # type: ignore[arg-type]
    assert month_range(chain, date(2026, 6, 1), unit=1, lo=54) is None  # type: ignore[arg-type]
    grown = month_range(FakeChain(head=1000), date(2026, 5, 1), unit=10, lo=24)  # type: ignore[arg-type]
    assert grown is not None and units(*grown, 10)[:3] == units(24, 53, 10)


@pytest.mark.unit
def test_fetch_months_one_folder_per_month(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Months are fetched in order into raw/YYYY-MM/ up to the head or `last_month`; a failed unit
    stops the run."""
    chain = FakeChain(head=60)
    calls: list[tuple[int, int, str, str]] = []

    def fake_range(
        url: str,
        start: int,
        end: int,
        unit: int,
        workers: int,
        out: str,
        on_unit: object,
        source: str,
    ) -> dict:
        """Record the range and folder; fetch nothing."""
        calls.append((start, end, out.rsplit("/", 1)[-1], source))
        return {"failed_units": 0}

    monkeypatch.setattr(fetch, "RPC", lambda url: chain)
    monkeypatch.setattr(fetch, "fetch_range", fake_range)
    folders = fetch_months("x", tmp_path, date(2026, 4, 1), 10, 2)
    assert calls == [(0, 23, "2026-04", "order_filled_v2"), (24, 53, "2026-05", "order_filled_v2")]
    assert folders == [tmp_path / "2026-04", tmp_path / "2026-05"]
    calls.clear()
    fetch_months("x", tmp_path, date(2026, 4, 1), 10, 2, source="fee_refunded",
                 last_month=date(2026, 4, 28))  # fmt: skip
    assert calls == [(0, 23, "2026-04", "fee_refunded")]
    monkeypatch.setattr(fetch, "fetch_range", lambda *a: {"failed_units": 1})
    with pytest.raises(RuntimeError, match="1 units failed"):
        fetch_months("x", tmp_path, date(2026, 4, 1), 10, 2)


@pytest.mark.unit
def test_fetch_range_with_every_unit_done_starts_no_pool(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A folder whose units are all done is walked without a process pool."""

    def no_pool(*a: object, **k: object) -> None:
        """Fail: a pool for zero jobs."""
        raise AssertionError("a pool was started")

    monkeypatch.setattr(fetch, "RPC", lambda url: None)
    monkeypatch.setattr(fetch, "check_range", lambda rpc, start, end: None)
    monkeypatch.setattr(fetch, "Pool", no_pool)
    manifest(tmp_path, [(0, 9, "ok"), (10, 19, "ok"), (20, 23, "ok")])
    summary = fetch.fetch_range("x", 0, 23, 10, 4, str(tmp_path))
    assert summary["units"] == 0 and summary["failed_units"] == 0


def fake_pool(status: str) -> type:
    """A stand-in for `multiprocessing.Pool` that starts no process: every unit's record has
    `status`, "ok" or "failed" (as when the node refuses connections)."""

    class FakePool:
        """The pool: runs no `fetch_unit`, yields one record per unit in order."""

        def __init__(self, *a: object) -> None:
            """Ignore the pool's arguments."""

        def __enter__(self) -> "FakePool":
            """The pool itself."""
            return self

        def __exit__(self, *a: object) -> None:
            """Nothing to close."""

        def imap_unordered(self, fn: object, jobs: list) -> object:
            """Each unit's record."""
            for a, b, _, _ in jobs:
                rec = {"first": a, "last": b, "status": status}
                yield rec | ({"logs": 0} if status == "ok" else {"error": "ConnectionError()"})

    return FakePool


def offline_run(monkeypatch: pytest.MonkeyPatch, status: str, node_up: bool = False) -> None:
    """Run `fetch_range` with no node: every unit's record has `status`, and the node answers its
    probe when `node_up`."""
    monkeypatch.setattr(fetch, "RPC", lambda url: None)
    monkeypatch.setattr(fetch, "check_range", lambda rpc, start, end: None)
    monkeypatch.setattr(fetch, "Pool", fake_pool(status))
    monkeypatch.setattr(fetch, "answers", lambda url: node_up)


@pytest.mark.unit
def test_fetch_range_stops_when_the_node_is_down(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With the node down, the run stops after twice `workers` failed units in a row instead of
    failing every unit of the month; the failures are in the manifest, for the next run."""
    offline_run(monkeypatch, "failed")
    with pytest.raises(RuntimeError, match="4 units in a row failed"):
        fetch.fetch_range("x", 0, 99, 10, 2, str(tmp_path))
    assert [r["status"] for r in fetch.latest_records(tmp_path).values()] == ["failed"] * 4


@pytest.mark.unit
def test_fetch_range_goes_on_while_the_node_answers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Units that fail on a node that answers (blocks it cannot serve) do not stop the run: every
    unit is tried and counted failed."""
    offline_run(monkeypatch, "failed", node_up=True)
    assert fetch.fetch_range("x", 0, 99, 10, 2, str(tmp_path))["failed_units"] == 10


@pytest.mark.unit
def test_answers_is_whether_the_node_replies(monkeypatch: pytest.MonkeyPatch) -> None:
    """A node that returns a block number answers; one whose call raises does not."""
    monkeypatch.setattr(fetch, "RPC", lambda url: FakeNode(limit=10))
    assert fetch.answers("x")
    monkeypatch.setattr(fetch, "RPC", lambda url: UnitNode(down=True))
    assert not fetch.answers("x")


@pytest.mark.unit
def test_a_run_after_a_cut_off_record_keeps_its_own_records(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The run after a kill ends the cut-off line before it appends, so its first record is not
    glued to it and lost."""
    offline_run(monkeypatch, "ok")
    (tmp_path / "_manifest.jsonl").write_text('{"first": 0, "la')
    fetch.fetch_range("x", 0, 19, 10, 2, str(tmp_path))
    assert sorted(fetch.latest_records(tmp_path)) == [unit_name(0, 9), unit_name(10, 19)]


class UnitNode:
    """The node of one unit: eth_getLogs gives a log with and one without blockTimestamp, or fails
    when `down`; eth_getBlockByNumber gives the missing timestamp."""

    url, bytes_in = "fake", 0

    def __init__(self, down: bool = False) -> None:
        """A node that is up, or `down`."""
        self.down, self.latencies = down, []

    def call(self, method: str, params: list) -> list[dict]:
        """The unit's two logs, or a refused connection."""
        self.latencies.append(0.5)
        if self.down:
            raise ConnectionError("refused")
        return [
            {"blockNumber": "0xa", "blockTimestamp": "0x64", "logIndex": "0x0", "topics": ["0x1"]},
            {"blockNumber": "0xb", "logIndex": "0x2", "topics": [], "extra": "dropped"},
        ]

    def batch(self, calls: list[tuple[str, list]]) -> list[dict]:
        """The headers asked for, each with the timestamp 0x65."""
        return [{"number": p[0], "timestamp": "0x65"} for _, p in calls]


@pytest.mark.unit
def test_fetch_unit_writes_the_logs_as_received(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A unit is written under its final name with the raw schema, the node's hex strings kept and
    missing timestamps taken from the headers; its record is "ok" with the file's SHA-256."""
    monkeypatch.setattr(fetch, "_rpc", UnitNode())
    rec = fetch.fetch_unit((10, 19, str(tmp_path), "order_filled_v2"))
    path = tmp_path / unit_name(10, 19)
    assert (rec["status"], rec["logs"], rec["path"]) == ("ok", 2, str(path))
    assert rec["sha256"] == fetch.sha256(str(path))
    assert os.listdir(tmp_path) == [path.name]  # no temp file left
    df = pl.read_parquet(path)
    assert dict(df.schema) == fetch.RAW_SCHEMA
    assert df.select("blockNumber", "blockTimestamp", "logIndex").rows() == [
        ("0xa", "0x64", "0x0"),
        ("0xb", "0x65", "0x2"),
    ]


@pytest.mark.unit
def test_fetch_unit_records_a_failure_and_writes_no_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A unit whose calls keep failing is recorded as failed with its error, never as an empty
    file."""
    monkeypatch.setattr(fetch, "_rpc", UnitNode(down=True))
    monkeypatch.setattr(fetch.time, "sleep", lambda s: None)
    rec = fetch.fetch_unit((10, 10, str(tmp_path), "order_filled_v2"))
    assert rec["status"] == "failed" and "eth_getLogs failed 8 times" in rec["error"]
    assert rec["attempts"] == 8
    assert os.listdir(tmp_path) == []


@pytest.mark.unit
def test_a_manifest_line_cut_off_is_skipped(tmp_path: Path) -> None:
    """A record cut off mid-write, and the record appended after it on the same line, are skipped,
    so their units count as not fetched; the records before them stand."""
    manifest(tmp_path, [(0, 9, "ok")])
    with open(tmp_path / "_manifest.jsonl", "a") as f:
        f.write('{"first": 10, "last": 19, "sta')
        f.write(json.dumps({"first": 20, "last": 29, "status": "ok"}) + "\n")
    assert list(fetch.latest_records(tmp_path)) == [unit_name(0, 9)]


def test_next_month() -> None:
    """The first day of the next month, across a year end and from a month's last day."""
    assert next_month(date(2026, 1, 31)) == date(2026, 2, 1)
    assert next_month(date(2026, 12, 1)) == date(2027, 1, 1)


def manifest(folder: Path, records: list[tuple[int, int, str]]) -> None:
    """_manifest.jsonl of `records` (first, last, status), with a file for each "ok" unit."""
    for a, b, s in records:
        if s == "ok":
            (folder / unit_name(a, b)).touch()
    (folder / "_manifest.jsonl").write_text(
        "".join(json.dumps({"first": a, "last": b, "status": s}) + "\n" for a, b, s in records)
    )


def test_latest_status_takes_each_units_latest_record(tmp_path: Path) -> None:
    """A unit that failed and then succeeded is ok; one whose latest record failed is not."""
    assert latest_status(tmp_path) == {}
    manifest(tmp_path, [(1, 10, "failed"), (1, 10, "ok"), (21, 30, "ok"), (21, 30, "failed")])
    assert latest_status(tmp_path) == {unit_name(1, 10): "ok", unit_name(21, 30): "failed"}


@pytest.mark.unit
def test_manifest_logs_counts_each_units_latest_ok_record(tmp_path: Path) -> None:
    """A retried unit counts once, from its latest record; a unit whose latest record failed, or
    that is not among the files, counts nothing."""
    names = {unit_name(1, 10), unit_name(11, 20)}
    assert fetch.manifest_logs(tmp_path, names) == 0
    records = [(1, 10, "ok", 5), (1, 10, "ok", 7), (11, 20, "ok", 3), (11, 20, "failed", 0)]
    (tmp_path / "_manifest.jsonl").write_text("".join(
        json.dumps({"first": a, "last": b, "status": s, "logs": n}) + "\n" for a, b, s, n in records
    ))  # fmt: skip
    assert fetch.manifest_logs(tmp_path, names) == 7
    assert fetch.manifest_logs(tmp_path, {unit_name(11, 20)}) == 0


def test_todo_refetches_unrecorded_and_failed_units(tmp_path: Path) -> None:
    """A file whose latest record failed (a run that stopped before recording its retry), an ok
    record without its file, and a unit never reached are fetched again."""
    manifest(tmp_path, [(1, 10, "ok"), (11, 20, "failed"), (21, 30, "ok")])
    (tmp_path / unit_name(11, 20)).touch()
    (tmp_path / unit_name(21, 30)).unlink()
    grid = units(1, 40, 10)
    assert todo(tmp_path, grid) == [(11, 20), (21, 30), (31, 40)]


def test_failed_units_counts_the_units_an_interrupted_run_never_reached(tmp_path: Path) -> None:
    """Units of _range.json with no ok record are failed; a folder without it raises."""
    manifest(tmp_path, [(1, 10, "ok"), (21, 30, "failed")])
    with pytest.raises(ValueError, match="no _range.json"):
        failed_units(tmp_path)
    (tmp_path / "_range.json").write_text(json.dumps({"first": 1, "last": 40, "unit": 10}))
    assert failed_units(tmp_path) == [unit_name(a, b) for a, b in [(11, 20), (21, 30), (31, 40)]]


def test_batch_error_for_the_whole_batch(monkeypatch: pytest.MonkeyPatch) -> None:
    """A node that answers a batch with one error object raises RPCError, not a TypeError."""

    class Answer:
        content = b"{}"

        def raise_for_status(self):
            pass

        def json(self):
            return {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "too many"}}

    rpc = RPC("http://node")
    monkeypatch.setattr(rpc.session, "post", lambda *a, **k: Answer())
    with pytest.raises(RPCError, match="too many"):
        rpc.batch([("eth_blockNumber", [])] * 2)


@pytest.mark.unit
def test_write_range_leaves_an_unchanged_range(tmp_path: Path) -> None:
    """The same range leaves _range.json as it was (its time too); a new one replaces it."""
    f = tmp_path / "_range.json"
    write_range(tmp_path, {"first": 1, "last": 10, "unit": 10})
    os.utime(f, (1, 1))
    write_range(tmp_path, {"first": 1, "last": 10, "unit": 10})
    assert f.stat().st_mtime == 1
    write_range(tmp_path, {"first": 1, "last": 20, "unit": 10})
    assert json.loads(f.read_text())["last"] == 20
