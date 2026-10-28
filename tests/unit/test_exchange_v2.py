"""Tests for pmskills.exchange_v2: decoding, adaptive eth_getLogs splitting, the guards that keep
units valid, and the month grid."""

import json
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb
import polars as pl
import pytest

from pmskills.exchange_v2 import fetch
from pmskills.exchange_v2.contracts import EXCHANGES, FEE_REFUNDED, FEE_REFUNDED_OLD, ORDER_FILLED
from pmskills.exchange_v2.decode import decimal_ids, decode, finish, refunds_sql
from pmskills.exchange_v2.fetch import (
    RAW_SCHEMA,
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
)
from pmskills.exchange_v2.rpc import RPC, RPCError

CTF = "0xe111180000d2663c0091e4f400237545b87b996b"
TOKEN = 2**255 + 5  # needs all 256 bits


def word(x: int) -> str:
    """One 32-byte ABI word, hex without 0x."""
    return f"{x:064x}"


def raw_log(maker_amount: int = 1_000_000) -> dict:
    """An OrderFilled log as eth_getLogs returns it."""
    return {
        "address": CTF,
        "topics": [ORDER_FILLED, "0x" + "11" * 32, "0x" + "0" * 24 + "aa" * 20, "0x" + "0" * 24 + "bb" * 20],
        "data": "0x" + word(1) + word(TOKEN) + word(maker_amount) + word(2_000_000) + word(3)
        + "cc" * 32 + "dd" * 32,
        "blockNumber": hex(90130537), "blockHash": "0x" + "ee" * 32, "blockTimestamp": hex(1783900801),
        "transactionHash": "0x" + "ff" * 32, "transactionIndex": "0x4", "logIndex": "0x7",
        "removed": False,
    }  # fmt: skip


def decoded(tmp_path: Path, logs: list[dict]) -> pl.DataFrame:
    """Write logs as one raw unit file and decode it (`decode`, `finish`)."""
    pl.DataFrame(logs, schema=RAW_SCHEMA).write_parquet(tmp_path / unit_name(1, 2))
    return finish(decode(pl.scan_parquet(tmp_path / unit_name(1, 2))).collect())


@pytest.mark.unit
def test_decode_fields(tmp_path: Path) -> None:
    row = decoded(tmp_path, [raw_log()]).row(0, named=True)
    assert row["block_number"] == 90130537
    assert row["block_timestamp"].timestamp() == 1783900801
    assert (row["transaction_index"], row["log_index"]) == (4, 7)
    assert row["exchange"] == "ctf_v2"
    assert (row["maker"], row["taker"]) == ("0x" + "aa" * 20, "0x" + "bb" * 20)
    assert row["side"] == 1
    assert row["token_id"] == str(TOKEN)
    assert (row["maker_amount_filled"], row["taker_amount_filled"], row["fee"]) == (
        1_000_000,
        2_000_000,
        3,
    )
    assert (row["builder"], row["metadata"]) == ("0x" + "cc" * 32, "0x" + "dd" * 32)


@pytest.mark.unit
def test_decode_keeps_block_and_log_order_across_unit_files(tmp_path: Path) -> None:
    """Logs of several unit files read in one scan come out sorted by block and log index."""
    units = {(5, 8): [(6, 2), (5, 0), (6, 1)], (1, 4): [(4, 0), (2, 3)]}
    for (first, last), keys in units.items():
        logs = [raw_log() | {"blockNumber": hex(b), "logIndex": hex(i)} for b, i in keys]
        pl.DataFrame(logs, schema=RAW_SCHEMA).write_parquet(tmp_path / unit_name(first, last))
    df = finish(decode(pl.scan_parquet(tmp_path / "*.parquet")).collect())
    assert df.select("block_number", "log_index").rows() == [(2, 3), (4, 0), (5, 0), (6, 1), (6, 2)]


@pytest.mark.unit
def test_decode_amount_beyond_int64_fails(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="beyond Int64"):
        decoded(tmp_path, [raw_log(maker_amount=2**64)])


@pytest.mark.unit
def test_refunds_sql(tmp_path: Path) -> None:
    """A refund of the new module gives its order hash (topic 1) and refund (data word 2); one of
    the old module its recipient, asset and refund (data words 2-4). Other logs are skipped and a
    refund beyond Int64 fails."""
    refund = raw_log() | {
        "topics": [FEE_REFUNDED, "0x" + "11" * 32, "0x" + "0" * 24 + "aa" * 20, "0x" + word(9)],
        "data": "0x" + word(TOKEN) + word(250_000),
    }
    old = raw_log() | {
        "topics": [FEE_REFUNDED_OLD],
        "data": "0x" + "0" * 24 + "4d" * 20 + "0" * 24 + "aa" * 20 + word(TOKEN) + word(7),
    }
    raw = tmp_path / "raw.parquet"
    pl.DataFrame([refund, old, raw_log()], schema=RAW_SCHEMA).write_parquet(raw)
    tx = "0x" + "ff" * 32
    assert duckdb.sql(refunds_sql([raw]) + " order by order_hash").fetchall() == [
        (tx, "0x" + "11" * 32, None, None, 250_000),
        (tx, None, "0x" + "aa" * 20, word(TOKEN), 7),
    ]
    pl.DataFrame(
        [refund | {"data": "0x" + word(0) + word(2**64)}], schema=RAW_SCHEMA
    ).write_parquet(raw)
    with pytest.raises(duckdb.InvalidInputException, match="beyond Int64"):
        duckdb.sql(refunds_sql([raw])).fetchall()


def test_decimal_ids() -> None:
    """Hex token ids become decimal strings, all 256 bits kept."""
    hexes = pl.Series([word(TOKEN), word(0), word(TOKEN)])
    assert decimal_ids(hexes).to_list() == [str(TOKEN), "0", str(TOKEN)]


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
    """OrderFilled logs are asked of the exchanges only; FeeRefunded logs of any contract."""

    class Recorder:
        filters: list[dict] = []

        def call(self, method: str, params: list) -> list:
            self.filters.append(params[0])
            return []

    node = Recorder()
    get_logs(node, 1, 2, [0])  # type: ignore[arg-type]
    get_logs(node, 1, 2, [0], "fee_refunded")  # type: ignore[arg-type]
    assert node.filters[0] | {"fromBlock": 0} == {
        "fromBlock": 0, "toBlock": "0x2", "address": list(EXCHANGES), "topics": [[ORDER_FILLED]]
    }  # fmt: skip
    assert "address" not in node.filters[1]
    assert node.filters[1]["topics"] == [[FEE_REFUNDED, FEE_REFUNDED_OLD]]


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
    assert calls == [(0, 23, "2026-04", "order_filled"), (24, 53, "2026-05", "order_filled")]
    assert folders == [tmp_path / "2026-04", tmp_path / "2026-05"]
    calls.clear()
    fetch_months("x", tmp_path, date(2026, 4, 1), 10, 2, source="fee_refunded",
                 last_month=date(2026, 4, 28))  # fmt: skip
    assert calls == [(0, 23, "2026-04", "fee_refunded")]
    monkeypatch.setattr(fetch, "fetch_range", lambda *a: {"failed_units": 1})
    with pytest.raises(RuntimeError, match="1 units failed"):
        fetch_months("x", tmp_path, date(2026, 4, 1), 10, 2)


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
