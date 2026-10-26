"""Collector: decoding, adaptive eth_getLogs splitting, and the guards that keep units valid."""

import polars as pl
import pytest
from contracts import ORDER_FILLED
from decode import decode_dir
from fetch import RAW_SCHEMA, check_range, get_logs, off_grid, unit_name, units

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


def test_get_logs_splits_until_ranges_fit():
    calls = [0]
    logs = get_logs(FakeNode(limit=3), 100, 119, calls)  # type: ignore[arg-type]
    assert [int(lg["blockNumber"], 16) for lg in logs] == list(range(100, 120))
    assert calls[0] > 1


def test_check_range():
    assert check_range(FakeNode(1, head=500), 100, 500) is None  # type: ignore[arg-type]
    assert "past the node's head" in check_range(FakeNode(1, head=499), 100, 500)  # type: ignore[arg-type]
    assert "no receipts" in check_range(FakeNode(1, receipts=None), 100, 500)  # type: ignore[arg-type]
    err = RuntimeError("pruned")
    assert "no receipts" in check_range(FakeNode(1, receipts=err), 100, 500)  # type: ignore[arg-type]


def test_units_and_off_grid():
    grid = units(10, 25, 5)
    assert grid == [(10, 14), (15, 19), (20, 24), (25, 25)]
    same = {unit_name(10, 14), unit_name(25, 25)}
    assert off_grid(same, grid) == []
    other_unit = {unit_name(10, 19)}  # a run with --unit 10 into the same folder
    assert off_grid(same | other_unit, grid) == [unit_name(10, 19)]
