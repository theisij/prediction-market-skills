"""Tests for pmskills.process.fills: raw log units decoded into typed fills, and the refund query."""

from pathlib import Path

import duckdb
import polars as pl
import pytest

from pmskills.contracts import FEE_REFUNDED, FEE_REFUNDED_OLD, ORDER_FILLED_V1, ORDER_FILLED_V2
from pmskills.download.logs import RAW_SCHEMA, unit_name
from pmskills.process.fills import convert_v1_unit, decimal_ids, decode_v2, finish, refunds_sql

CTF = "0xe111180000d2663c0091e4f400237545b87b996b"
CTF_V1 = "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e"
TOKEN = 2**255 + 5  # needs all 256 bits


def word(x: int) -> str:
    """One 32-byte ABI word, hex without 0x."""
    return f"{x:064x}"


def raw_log(maker_amount: int = 1_000_000) -> dict:
    """An exchange V2 OrderFilled log as eth_getLogs returns it."""
    return {
        "address": CTF,
        "topics": [ORDER_FILLED_V2, "0x" + "11" * 32, "0x" + "0" * 24 + "aa" * 20, "0x" + "0" * 24 + "bb" * 20],
        "data": "0x" + word(1) + word(TOKEN) + word(maker_amount) + word(2_000_000) + word(3)
        + "cc" * 32 + "dd" * 32,
        "blockNumber": hex(90130537), "blockHash": "0x" + "ee" * 32, "blockTimestamp": hex(1783900801),
        "transactionHash": "0x" + "ff" * 32, "transactionIndex": "0x4", "logIndex": "0x7",
        "removed": False,
    }  # fmt: skip


def v1_log(maker_asset: int, taker_asset: int, maker_amount: int = 4_000_000) -> dict:
    """An exchange V1 OrderFilled log as eth_getLogs returns it."""
    data = [maker_asset, taker_asset, maker_amount, 10_000_000, 7]
    return raw_log() | {
        "address": CTF_V1,
        "topics": [ORDER_FILLED_V1, "0x" + "11" * 32, "0x" + "0" * 24 + "aa" * 20, "0x" + "0" * 24 + "bb" * 20],
        "data": "0x" + "".join(map(word, data)),
    }  # fmt: skip


def decoded(tmp_path: Path, logs: list[dict]) -> pl.DataFrame:
    """Write logs as one raw unit file and decode it (`decode_v2`, `finish`)."""
    pl.DataFrame(logs, schema=RAW_SCHEMA).write_parquet(tmp_path / unit_name(1, 2))
    return finish(decode_v2(pl.scan_parquet(tmp_path / unit_name(1, 2))).collect())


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
    df = finish(decode_v2(pl.scan_parquet(tmp_path / "*.parquet")).collect())
    assert df.select("block_number", "log_index").rows() == [(2, 3), (4, 0), (5, 0), (6, 1), (6, 2)]


@pytest.mark.unit
def test_decode_amount_beyond_int64_fails(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="beyond Int64"):
        decoded(tmp_path, [raw_log(maker_amount=2**64)])


@pytest.mark.unit
def test_v1_unit_is_typed(tmp_path: Path) -> None:
    """An exchange V1 unit becomes its fills in the columns the trade table reads: Unix seconds,
    accounts from the topics, asset ids as decimal strings ('0' is USDC), integer amounts and fee,
    transaction and order hash, and the log's key (block number, log index). Other logs of the unit are left out; an amount beyond Int64 fails
    the conversion and leaves no file."""
    raw, out = tmp_path / unit_name(1, 2), tmp_path / "interim" / unit_name(1, 2)
    pl.DataFrame([v1_log(0, TOKEN), raw_log()], schema=RAW_SCHEMA).write_parquet(raw)
    convert_v1_unit(raw, out)
    assert pl.read_parquet(out).rows(named=True) == [
        {
            "timestamp": 1783900801, "maker": "0x" + "aa" * 20, "taker": "0x" + "bb" * 20,
            "makerAssetId": "0", "takerAssetId": str(TOKEN), "makerAmountFilled": 4_000_000,
            "takerAmountFilled": 10_000_000, "fee": 7, "transactionHash": "0x" + "ff" * 32,
            "orderHash": "0x" + "11" * 32, "block_number": 90130537, "log_index": 7,
        }
    ]  # fmt: skip
    out.unlink()
    pl.DataFrame([v1_log(TOKEN, 0, maker_amount=2**63)], schema=RAW_SCHEMA).write_parquet(raw)
    with pytest.raises(ValueError, match="beyond Int64"):
        convert_v1_unit(raw, out)
    assert not out.exists()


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
