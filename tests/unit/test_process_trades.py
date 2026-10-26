"""Tests for pmskills.process.trades, on hand-written subgraph fills."""

import gzip
import json
import os
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from pmskills.config import CTF_EXCHANGE, NEGRISK_EXCHANGE
from pmskills.exchange_v2.contracts import ORDER_FILLED
from pmskills.exchange_v2.fetch import RAW_SCHEMA
from pmskills.paths import DataPaths
from pmskills.process.trades import process_trades

ALICE, BOB = "0xa11ce", "0xb0b"
CTF_V2 = "0xe111180000d2663c0091e4f400237545b87b996b"
# Exchange V2 accounts: the node's topics hold whole 20-byte addresses.
CAROL, DAVE = "0x" + "ca" * 20, "0x" + "da" * 20


def fill(
    ts: int,
    maker: str,
    taker: str,
    maker_asset: str,
    taker_asset: str,
    maker_amt: int,
    taker_amt: int,
) -> dict[str, Any]:
    """A raw `orderFilledEvents` record; amounts in millionths."""
    return {
        "id": f"0xt{ts}_0xo{maker}",
        "transactionHash": f"0xt{ts}",
        "timestamp": str(ts),
        "orderHash": f"0xo{maker}",
        "maker": {"id": maker},
        "taker": {"id": taker},
        "makerAssetId": maker_asset,
        "takerAssetId": taker_asset,
        "makerAmountFilled": str(maker_amt),
        "takerAmountFilled": str(taker_amt),
        "fee": "0",
    }


def write(path: Path, records: list[dict[str, Any]], gz: bool = True) -> None:
    """Write records as a JSON lines file, gzipped unless `gz` is False."""
    path.parent.mkdir(parents=True, exist_ok=True)
    text = "".join(json.dumps(r) + "\n" for r in records)
    path.write_bytes(gzip.compress(text.encode()) if gz else text.encode())


def market_table(base: Path) -> DataPaths:
    """A data folder whose market table has market 1 (event 10) with tokens 11 and 12."""
    paths = DataPaths(base)
    paths.interim_dir.mkdir(parents=True)
    pl.DataFrame(
        {
            "market_id": [1],
            "event_id": [10],
            "token_first": ["11"],
            "token_second": ["12"],
            "outcome_first": ["Yes"],
            "outcome_second": ["No"],
            "payoff_first": [1.0],
            "payoff_second": [0.0],
        }
    ).write_parquet(paths.interim_markets_file)
    return paths


def v2_log(ts: int, maker: str, taker: str, side: int, token: int, maker_amt: int,
           taker_amt: int, log_index: int) -> dict[str, Any]:  # fmt: skip
    """An exchange V2 OrderFilled log as the node returns it; amounts in millionths."""
    words = [side, token, maker_amt, taker_amt, 0, 0, 0]
    return {
        "address": CTF_V2, "blockNumber": hex(ts), "blockHash": "0x" + "00" * 32,
        "blockTimestamp": hex(ts), "transactionHash": "0x" + "00" * 32, "transactionIndex": "0x0",
        "logIndex": hex(log_index), "removed": False,
        "topics": [ORDER_FILLED, "0x" + "00" * 32, "0x" + maker[2:].zfill(64), "0x" + taker[2:].zfill(64)],
        "data": "0x" + "".join(f"{w:064x}" for w in words),
    }  # fmt: skip


@pytest.fixture
def table(tmp_path: Path) -> pl.DataFrame:
    """The trade table of two months of fills in tokens 11 and 12 of market 1 (event 10) and in
    an unknown token 99, one of them of no shares; a `.part` day is still downloading. The data
    folder's name has a quote, which must not break the SQL."""
    paths = market_table(tmp_path / "it's data")
    jan = paths.raw_trades_dir / "2024-01"
    write(
        jan / "trades_2024-01-31.jsonl.gz",
        [
            # Alice buys 10 shares of token 11 at 0.40 from Bob's resting order: her taker order.
            fill(1706659200, ALICE, CTF_EXCHANGE, "0", "11", 4_000_000, 10_000_000),
            fill(1706659200, BOB, ALICE, "11", "0", 10_000_000, 4_000_000),
        ],
    )
    write(jan / "trades_2024-01-30.jsonl.part", [fill(1, ALICE, BOB, "0", "11", 1, 1)], gz=False)
    write(
        paths.raw_trades_dir / "2024-02" / "trades_2024-02-01.jsonl.gz",
        # Bob sells 5 shares of token 12 at 0.25 with a NegRisk taker order; a fill in token 99;
        # Alice pays 1 USDC for no shares of token 11.
        [
            fill(1706745600, BOB, NEGRISK_EXCHANGE, "12", "0", 5_000_000, 1_250_000),
            fill(1706745601, ALICE, BOB, "0", "99", 1_000_000, 2_000_000),
            fill(1706745602, ALICE, BOB, "0", "11", 1_000_000, 0),
        ],
    )
    files = process_trades(paths)
    assert [f.name for f in files] == ["2024-01.parquet", "2024-02.parquet"]
    assert all(pl.read_parquet(f)["timestamp"].is_sorted() for f in files)
    return pl.read_parquet(files).sort("timestamp", "account")


@pytest.mark.unit
def test_one_row_per_finished_fill(table: pl.DataFrame) -> None:
    """Every fill of a finished day is a row, unknown tokens included; `.part` days are not."""
    assert table.height == 5


@pytest.mark.unit
def test_direction_amounts_and_price(table: pl.DataFrame) -> None:
    """Direction, shares, USDC and price come from which asset is USDC, in whole units; a fill of
    no shares has no price."""
    cols = ["account", "counterparty", "token_id", "direction", "shares", "usdc", "price"]
    assert table.select(cols).rows() == [
        (ALICE, CTF_EXCHANGE, "11", 1, 10.0, 4.0, 0.4),
        (BOB, ALICE, "11", -1, 10.0, 4.0, 0.4),
        (BOB, NEGRISK_EXCHANGE, "12", -1, 5.0, 1.25, 0.25),
        (ALICE, BOB, "99", 1, 2.0, 1.0, 0.5),
        (ALICE, BOB, "11", 1, 0.0, 1.0, None),
    ]
    assert table["timestamp"][0] == datetime(2024, 1, 31, tzinfo=UTC)


@pytest.mark.unit
def test_taker_flag(table: pl.DataFrame) -> None:
    """A fill is a taker order when its taker is either exchange contract."""
    assert table["is_taker"].to_list() == [True, False, True, False, False]


@pytest.mark.unit
def test_market_and_event_ids(table: pl.DataFrame) -> None:
    """Both tokens of a market get its ids; a token in no market gets nulls."""
    assert table["market_id"].to_list() == [1, 1, 1, None, 1]
    assert table["event_id"].to_list() == [10, 10, 10, None, 10]


@pytest.mark.unit
def test_cutover_month_has_both_exchanges(tmp_path: Path) -> None:
    """The month of the cutover holds the exchange V1 days and the exchange V2 logs, in time order;
    exchange V2 rows take direction and amounts from the maker's side and are taker orders when
    their taker is an exchange V2 contract."""
    paths = market_table(tmp_path)
    write(
        paths.raw_trades_dir / "2026-04" / "trades_2026-04-28.jsonl.gz",
        [fill(1777370000, ALICE, BOB, "0", "11", 4_000_000, 10_000_000)],
    )
    april, may = (
        paths.raw_trades_exchange_v2_dir / "2026-04",
        paths.raw_trades_exchange_v2_dir / "2026-05",
    )
    april.mkdir(parents=True)
    may.mkdir()
    pl.DataFrame(
        [
            # Carol buys 10 shares of token 12 for 3 pUSD with a taker order; Dave sells them.
            v2_log(1777390000, CAROL, CTF_V2, 0, 12, 3_000_000, 10_000_000, 1),
            v2_log(1777390000, DAVE, CAROL, 1, 12, 10_000_000, 3_000_000, 2),
        ],
        schema=RAW_SCHEMA,
    ).write_parquet(april / "0000000001_0000000002.parquet")
    pl.DataFrame(
        [v2_log(1777600000, CAROL, DAVE, 1, 2**255, 1_000_000, 500_000, 0)], schema=RAW_SCHEMA
    ).write_parquet(may / "0000000003_0000000004.parquet")
    files = process_trades(paths)
    assert [f.name for f in files] == ["2026-04.parquet", "2026-05.parquet"]
    cols = ["account", "counterparty", "token_id", "direction", "shares", "usdc", "price",
            "is_taker", "market_id"]  # fmt: skip
    assert pl.read_parquet(files[0]).select(cols).rows() == [
        (ALICE, BOB, "11", 1, 10.0, 4.0, 0.4, False, 1),
        (CAROL, CTF_V2, "12", 1, 10.0, 3.0, 0.3, True, 1),
        (DAVE, CAROL, "12", -1, 10.0, 3.0, 0.3, False, 1),
    ]
    assert pl.read_parquet(files[1]).select(cols).rows() == [
        (CAROL, DAVE, str(2**255), -1, 1.0, 0.5, 0.5, False, None)
    ]
    assert pl.read_parquet(files[1])["timestamp"][0] == datetime.fromtimestamp(1777600000, UTC)


@pytest.mark.unit
def test_months_newer_than_their_inputs_are_kept(tmp_path: Path) -> None:
    """A rerun rebuilds only the months whose raw files or market table changed since."""
    paths = market_table(tmp_path)
    for day in ("2024-01-31", "2024-02-01"):
        write(paths.raw_trades_dir / day[:7] / f"trades_{day}.jsonl.gz",
              [fill(1706659200, ALICE, BOB, "0", "11", 1, 1)])  # fmt: skip
    assert len(process_trades(paths)) == 2
    assert process_trades(paths) == []
    feb = paths.raw_trades_dir / "2024-02" / "trades_2024-02-01.jsonl.gz"
    os.utime(feb, (time.time() + 10, time.time() + 10))
    assert [f.name for f in process_trades(paths)] == ["2024-02.parquet"]
    os.utime(paths.interim_markets_file, (time.time() + 20, time.time() + 20))
    assert len(process_trades(paths)) == 2
