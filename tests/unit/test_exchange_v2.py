"""Tests for pmskills.exchange_v2: decoding, adaptive eth_getLogs splitting, the guards that keep
units valid, and the month grid."""

import json
from datetime import UTC, date, datetime

import polars as pl
import pytest

from pmskills.exchange_v2 import decode, fetch
from pmskills.exchange_v2.contracts import ORDER_FILLED
from pmskills.exchange_v2.decode import decode_dir
from pmskills.exchange_v2.fetch import (
    RAW_SCHEMA,
    check_range,
    failed_units,
    fetch_months,
    get_logs,
    month_range,
    off_grid,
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


def write_raw(tmp_path, logs: list[dict]) -> str:
    """Write logs as one raw unit file and return the raw folder."""
    pl.DataFrame(logs, schema=RAW_SCHEMA).write_parquet(tmp_path / unit_name(1, 2))
    return str(tmp_path)


@pytest.mark.unit
def test_decode_fields(tmp_path):
    row = decode_dir(write_raw(tmp_path, [raw_log()])).row(0, named=True)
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
def test_decode_in_batches_keeps_every_row_in_order(tmp_path, monkeypatch):
    """Unit files decoded one batch each give the rows of all files, sorted by block and log."""
    monkeypatch.setattr(decode, "BATCH_FILES", 1)
    units = {(5, 8): [(6, 2), (5, 0), (6, 1)], (1, 4): [(4, 0), (2, 3)], (9, 12): [(9, 0)]}
    for (first, last), keys in units.items():
        logs = [raw_log() | {"blockNumber": hex(b), "logIndex": hex(i)} for b, i in keys]
        pl.DataFrame(logs, schema=RAW_SCHEMA).write_parquet(tmp_path / unit_name(first, last))
    df = decode_dir(str(tmp_path), ["block_number", "log_index", "maker"])
    assert df.columns == ["block_number", "log_index", "maker", "token_id"]
    assert df.select("block_number", "log_index").rows() == [
        (2, 3),
        (4, 0),
        (5, 0),
        (6, 1),
        (6, 2),
        (9, 0),
    ]


@pytest.mark.unit
def test_decode_amount_beyond_int64_fails(tmp_path):
    with pytest.raises(ValueError, match="beyond Int64"):
        decode_dir(write_raw(tmp_path, [raw_log(maker_amount=2**64)]))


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
def test_get_logs_splits_until_ranges_fit():
    calls = [0]
    logs = get_logs(FakeNode(limit=3), 100, 119, calls)  # type: ignore[arg-type]
    assert [int(lg["blockNumber"], 16) for lg in logs] == list(range(100, 120))
    assert calls[0] > 1


@pytest.mark.unit
def test_check_range():
    assert check_range(FakeNode(1, head=500), 100, 500) is None  # type: ignore[arg-type]
    assert "past the node's head" in check_range(FakeNode(1, head=499), 100, 500)  # type: ignore[arg-type]
    assert "no receipts" in check_range(FakeNode(1, receipts=None), 100, 500)  # type: ignore[arg-type]
    err = RuntimeError("pruned")
    assert "no receipts" in check_range(FakeNode(1, receipts=err), 100, 500)  # type: ignore[arg-type]


@pytest.mark.unit
def test_units_and_off_grid():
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
def test_month_range_whole_and_running_months():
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
def test_fetch_months_one_folder_per_month(tmp_path, monkeypatch):
    """Months are fetched in order into raw/YYYY-MM/ up to the head; a failed unit stops the run."""
    chain = FakeChain(head=60)
    calls = []

    def fake_range(url, start, end, unit, workers, out, on_unit):
        calls.append((start, end, out.rsplit("/", 1)[-1]))
        return {"failed_units": 0}

    monkeypatch.setattr(fetch, "RPC", lambda url: chain)
    monkeypatch.setattr(fetch, "fetch_range", fake_range)
    folders = fetch_months("x", tmp_path, date(2026, 4, 1), 10, 2)
    assert calls == [(0, 23, "2026-04"), (24, 53, "2026-05")]
    assert folders == [tmp_path / "2026-04", tmp_path / "2026-05"]
    monkeypatch.setattr(fetch, "fetch_range", lambda *a: {"failed_units": 1})
    with pytest.raises(RuntimeError, match="1 units failed"):
        fetch_months("x", tmp_path, date(2026, 4, 1), 10, 2)


def test_failed_units_takes_each_units_latest_record(tmp_path):
    """A unit that failed and then succeeded is done; one whose latest record failed is not."""
    records = [(1, 10, "failed"), (11, 20, "ok"), (1, 10, "ok"), (21, 30, "ok"), (21, 30, "failed")]
    (tmp_path / "_manifest.jsonl").write_text(
        "".join(json.dumps({"first": a, "last": b, "status": s}) + "\n" for a, b, s in records)
    )
    assert failed_units(tmp_path) == [unit_name(21, 30)]


def test_batch_error_for_the_whole_batch(monkeypatch):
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
