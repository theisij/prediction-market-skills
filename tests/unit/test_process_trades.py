"""Tests for pmskills.process.trades, on hand-written subgraph fills."""

import gzip
import json
import os
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import polars as pl
import pytest

from pmskills.config import BUILD_VERSIONS, CTF_EXCHANGE, NEGRISK_EXCHANGE
from pmskills.exchange_v2.contracts import EXCHANGE_V3, FEE_REFUNDED, FEE_REFUNDED_OLD, ORDER_FILLED
from pmskills.exchange_v2.fetch import RAW_SCHEMA, unit_name
from pmskills.paths import DataPaths, start_rebuild
from pmskills.process import trades
from pmskills.process.trades import month_inputs, month_sources, process_trades, stale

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
    fee: int = 0,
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
        "fee": str(fee),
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
           taker_amt: int, log_index: int, fee: int = 0,
           contract: str = CTF_V2) -> dict[str, Any]:  # fmt: skip
    """An exchange V2 OrderFilled log as the node returns it; amounts in millionths."""
    words = [side, token, maker_amt, taker_amt, fee, 0, 0]
    return {
        "address": contract, "blockNumber": hex(ts), "blockHash": "0x" + "00" * 32,
        "blockTimestamp": hex(ts), "transactionHash": "0x" + "00" * 32, "transactionIndex": "0x0",
        "logIndex": hex(log_index), "removed": False,
        "topics": [ORDER_FILLED, "0x" + "00" * 32, "0x" + maker[2:].zfill(64), "0x" + taker[2:].zfill(64)],
        "data": "0x" + "".join(f"{w:064x}" for w in words),
    }  # fmt: skip


def refund_log(tx: str, order: str, asset: int, refund: int) -> dict[str, Any]:
    """A FeeRefunded log of the new fee module as the node returns it; the refund in millionths."""
    return {
        "address": "0x" + "fe" * 20, "blockNumber": "0x1", "blockHash": "0x" + "00" * 32,
        "blockTimestamp": "0x1", "transactionHash": tx, "transactionIndex": "0x0",
        "logIndex": "0x0", "removed": False,
        "topics": [FEE_REFUNDED, order, "0x" + "00" * 32, "0x" + "00" * 32],
        "data": f"0x{asset:064x}{refund:064x}",
    }  # fmt: skip


def old_refund_log(tx: str, to: str, asset: int, refund: int) -> dict[str, Any]:
    """A FeeRefunded log of the old fee module, which names the recipient but not the order."""
    return refund_log(tx, "", 0, 0) | {
        "topics": [FEE_REFUNDED_OLD],
        "data": "0x" + "0" * 64 + to[2:].zfill(64) + f"{asset:064x}{refund:064x}",
    }


def no_refunds(paths: DataPaths, *months: str) -> None:
    """Fee refund folders, with one unit and no refunds, for `months`."""
    for month in months:
        write_unit(paths.raw_fee_refunds_dir / month, 1, 2, [])


def write_unit(folder: Path, first: int, last: int, logs: list[dict], status: str = "ok") -> None:
    """One unit of raw logs as `fetch_range` leaves it: its raw file when ok, its manifest
    record, and the folder's range (_range.json) widened to cover it."""
    folder.mkdir(parents=True, exist_ok=True)
    rng = folder / "_range.json"
    r = json.loads(rng.read_text()) if rng.exists() else {"first": first, "last": last}
    r = {"first": min(r["first"], first), "last": max(r["last"], last), "unit": last - first + 1}
    rng.write_text(json.dumps(r))
    if status == "ok":
        pl.DataFrame(logs, schema=RAW_SCHEMA).write_parquet(folder / unit_name(first, last))
    with open(folder / "_manifest.jsonl", "a") as f:
        f.write(json.dumps({"first": first, "last": last, "status": status}) + "\n")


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
    no_refunds(paths, "2024-01", "2024-02")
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
    no_refunds(paths, "2026-04")
    write_unit(
        paths.raw_trades_exchange_v2_dir / "2026-04",
        1,
        2,
        [
            # Carol buys 10 shares of token 12 for 3 pUSD with a taker order; Dave sells them.
            v2_log(1777390000, CAROL, CTF_V2, 0, 12, 3_000_000, 10_000_000, 1),
            v2_log(1777390000, DAVE, CAROL, 1, 12, 10_000_000, 3_000_000, 2),
        ],
    )
    write_unit(
        paths.raw_trades_exchange_v2_dir / "2026-05",
        3,
        4,
        [v2_log(1777600000, CAROL, DAVE, 1, 2**255, 1_000_000, 500_000, 0)],
    )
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
    no_refunds(paths, "2024-01", "2024-02")
    assert len(process_trades(paths)) == 2
    assert process_trades(paths) == []
    feb = paths.raw_trades_dir / "2024-02" / "trades_2024-02-01.jsonl.gz"
    os.utime(feb, (time.time() + 10, time.time() + 10))
    assert [f.name for f in process_trades(paths)] == ["2024-02.parquet"]
    os.utime(paths.interim_markets_file, (time.time() + 20, time.time() + 20))
    assert len(process_trades(paths)) == 2


@pytest.mark.unit
def test_month_with_failed_units_is_not_built(tmp_path: Path) -> None:
    """An exchange V2 month whose latest record for a unit is a failure stops the build."""
    paths = market_table(tmp_path)
    april = paths.raw_trades_exchange_v2_dir / "2026-04"
    write_unit(april, 1, 2, [v2_log(1777390000, CAROL, DAVE, 0, 12, 1, 1, 0)])
    write_unit(april, 3, 4, [], status="failed")
    with pytest.raises(ValueError, match="2026-04: 1 exchange V2 units failed"):
        process_trades(paths)
    assert not paths.interim_trades_dir.joinpath("2026-04.parquet").exists()
    write_unit(april, 3, 4, [v2_log(1777390001, CAROL, DAVE, 0, 12, 1, 1, 0)])
    assert len(process_trades(paths)) == 1


@pytest.mark.unit
def test_file_written_during_a_build_rebuilds_its_month(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A raw file that lands while its month is being built is taken up by the next run."""
    paths = market_table(tmp_path)
    jan = paths.raw_trades_dir / "2024-01"
    write(jan / "trades_2024-01-30.jsonl.gz", [fill(1706572800, ALICE, BOB, "0", "11", 1, 1)])
    no_refunds(paths, "2024-01")
    build = trades.build_month

    def build_while_downloading(*args: Any) -> int:
        write(jan / "trades_2024-01-31.jsonl.gz", [fill(1706659200, ALICE, BOB, "0", "11", 1, 1)])
        return build(*args)

    monkeypatch.setattr(trades, "build_month", build_while_downloading)
    [out] = process_trades(paths)
    assert pl.read_parquet(out).height == 1
    monkeypatch.setattr(trades, "build_month", build)
    assert process_trades(paths) == [out]
    assert pl.read_parquet(out).height == 2
    assert process_trades(paths) == []


@pytest.mark.unit
def test_month_inputs_leave_out_unfinished_downloads(tmp_path: Path) -> None:
    """A month with only a day still downloading has no inputs yet; an exchange V2 folder counts
    even if all its units failed, so `failed_units` can stop it; a month's fee refund folder comes
    with it."""
    paths = DataPaths(tmp_path)
    write(paths.raw_trades_dir / "2024-01" / "trades_2024-01-31.jsonl.gz", [])
    write(paths.raw_trades_dir / "2024-02" / "trades_2024-02-01.jsonl.part", [], gz=False)
    no_refunds(paths, "2024-01", "2024-03")
    write_unit(paths.raw_trades_exchange_v2_dir / "2026-04", 1, 2, [])
    write_unit(paths.raw_trades_exchange_v2_dir / "2026-05", 3, 4, [], status="failed")
    v1, v2 = paths.raw_trades_dir, paths.raw_trades_exchange_v2_dir
    assert month_inputs(paths) == {
        "2024-01": (
            [v1 / "2024-01" / "trades_2024-01-31.jsonl.gz"],
            paths.raw_fee_refunds_dir / "2024-01",
            None,
        ),
        "2026-04": ([], None, v2 / "2026-04"),
        "2026-05": ([], None, v2 / "2026-05"),
    }


@pytest.mark.unit
def test_month_sources_are_the_converted_files(tmp_path: Path) -> None:
    """A month's build reads its converted days and units, and its refund units only with days."""
    paths = DataPaths(tmp_path)
    day = paths.raw_trades_dir / "2024-01" / "trades_2024-01-31.jsonl.gz"
    unit = paths.raw_trades_exchange_v2_dir / "2026-04" / unit_name(1, 2)
    refunds = paths.raw_fee_refunds_dir / "2024-01"
    write_unit(refunds, 1, 2, [])
    assert month_sources(paths, [day], refunds, [unit]) == (
        [paths.exchange_v1_day_file(day)],
        [refunds / unit_name(1, 2)],
        [paths.exchange_v2_unit_file(unit)],
    )
    assert month_sources(paths, [], refunds, [])[1] == []


@pytest.mark.unit
def test_stale_pairs(tmp_path: Path) -> None:
    """A converted file is stale when missing or older than its raw file."""
    raw, out = tmp_path / "raw", tmp_path / "out"
    raw.touch()
    assert stale([(raw, out)]) == [(raw, out)]
    out.touch()
    os.utime(raw, (100, 100))
    assert stale([(raw, out)]) == []


@pytest.mark.unit
def test_v2_month_whose_download_fetched_no_unit_is_not_built(tmp_path: Path) -> None:
    """A download stopped before its first unit leaves only _range.json; the month is not built
    without its exchange V2 fills."""
    paths = market_table(tmp_path)
    april = paths.raw_trades_exchange_v2_dir / "2026-04"
    april.mkdir(parents=True)
    (april / "_range.json").write_text(json.dumps({"first": 1, "last": 4, "unit": 2}))
    with pytest.raises(ValueError, match="2026-04: 2 exchange V2 units failed or missing"):
        process_trades(paths)


@pytest.mark.unit
def test_exchange_v1_fees_net_of_refunds(tmp_path: Path) -> None:
    """An exchange V1 fee is in tokens on a buy, valued at the fill price, and in USDC on a sell,
    less the refund of the same order in the same transaction, or the old module's refund of the
    account and asset in it, split by fee; a fill of no shares has fee 0."""
    paths = market_table(tmp_path)
    write(
        paths.raw_trades_dir / "2024-01" / "trades_2024-01-31.jsonl.gz",
        [
            # Alice buys 10 shares at 0.40 and is charged 0.2 shares, 0.05 of them refunded; Bob
            # sells them and is charged 0.1 USDC, refunded in another transaction only.
            fill(1706659200, ALICE, CTF_EXCHANGE, "0", "11", 4_000_000, 10_000_000, fee=200_000),
            fill(1706659200, BOB, ALICE, "11", "0", 10_000_000, 4_000_000, fee=100_000),
            fill(1706659201, ALICE, BOB, "0", "11", 1_000_000, 0, fee=100_000),
            # Carol buys 10 shares at 0.5 in two orders charged 0.3 and 0.1 shares; the old module
            # refunds her 0.2 shares, split 0.15 and 0.05.
            {
                **fill(1706659202, CAROL, ALICE, "0", "12", 2_500_000, 5_000_000, fee=300_000),
                "orderHash": "0xo1",
            },
            {
                **fill(1706659202, CAROL, ALICE, "0", "12", 2_500_000, 5_000_000, fee=100_000),
                "orderHash": "0xo2",
            },
        ],
    )
    write_unit(
        paths.raw_fee_refunds_dir / "2024-01",
        1,
        2,
        [
            refund_log("0xt1706659200", f"0xo{ALICE}", 11, 50_000),
            refund_log("0xt1", f"0xo{BOB}", 0, 30_000),
            old_refund_log("0xt1706659202", CAROL, 12, 200_000),
            old_refund_log("0xt1706659202", CAROL, 0, 999_000),  # USDC: matches no fee
        ],
    )
    [out] = process_trades(paths)
    fees = pl.read_parquet(out).sort("timestamp", "account", "fee")["fee"]
    assert fees.to_list() == pytest.approx([0.06, 0.1, 0.0, 0.025, 0.075])
    # with no old refunds in the month, Carol pays her full fees
    write_unit(
        paths.raw_fee_refunds_dir / "2024-01",
        1,
        2,
        [refund_log("0xt1706659200", f"0xo{ALICE}", 11, 50_000)],
    )
    out.unlink()
    process_trades(paths)
    fees = pl.read_parquet(out).sort("timestamp", "account", "fee")["fee"]
    assert fees.to_list() == pytest.approx([0.06, 0.1, 0.0, 0.05, 0.15])


@pytest.mark.unit
def test_old_refund_on_fills_without_fee_leaves_the_fee_zero(tmp_path: Path) -> None:
    """An old-module refund whose fills show no fee has nothing to split by: the fee is 0, not
    NaN (0 / 0), which would stop the account-event table."""
    paths = market_table(tmp_path)
    write(
        paths.raw_trades_dir / "2024-01" / "trades_2024-01-31.jsonl.gz",
        [fill(1706659202, CAROL, ALICE, "0", "12", 2_500_000, 5_000_000)],
    )
    write_unit(
        paths.raw_fee_refunds_dir / "2024-01",
        1,
        2,
        [old_refund_log("0xt1706659202", CAROL, 12, 100_000)],
    )
    [out] = process_trades(paths)
    assert pl.read_parquet(out)["fee"].to_list() == [0.0]


@pytest.mark.unit
def test_exchange_v1_month_needs_fee_refunds(tmp_path: Path) -> None:
    """A month of exchange V1 fills with no fee refund folder, or with a failed refund unit, stops
    the build, so fees are never left gross."""
    paths = market_table(tmp_path)
    write(paths.raw_trades_dir / "2024-01" / "trades_2024-01-31.jsonl.gz",
          [fill(1706659200, ALICE, BOB, "0", "11", 1, 1)])  # fmt: skip
    with pytest.raises(ValueError, match="2024-01: no fee refunds"):
        process_trades(paths)
    no_refunds(paths, "2024-01")
    write_unit(paths.raw_fee_refunds_dir / "2024-01", 3, 4, [], status="failed")
    with pytest.raises(ValueError, match="2024-01: 1 fee refund units failed"):
        process_trades(paths)


@pytest.mark.unit
def test_exchange_v2_fees_and_parlays(tmp_path: Path) -> None:
    """An exchange V2 fee is pUSD; ExchangeV3 fills of parlays (token module 03) are left out, its
    binary fills and other exchanges' tokens that start with 03 are kept."""
    paths = market_table(tmp_path)
    binary, parlay = 1 << 248, 3 << 248
    write_unit(
        paths.raw_trades_exchange_v2_dir / "2026-05",
        1,
        2,
        [
            v2_log(1777600000, CAROL, CTF_V2, 0, 12, 3_000_000, 10_000_000, 0, fee=30_000),
            v2_log(1777600001, CAROL, DAVE, 0, parlay, 1, 1, 0, contract=EXCHANGE_V3),
            v2_log(1777600002, CAROL, DAVE, 0, binary, 1, 1, 0, contract=EXCHANGE_V3),
            v2_log(1777600003, CAROL, DAVE, 0, parlay, 1, 1, 0),
        ],
    )
    [out] = process_trades(paths)
    assert pl.read_parquet(out).select("token_id", "fee").rows() == [
        ("12", 0.03),
        (str(binary), 0.0),
        (str(parlay), 0.0),
    ]


@pytest.mark.unit
def test_v1_day_is_typed(tmp_path: Path) -> None:
    """A converted exchange V1 day holds the read fields with integer amounts and plain account
    ids; an amount beyond Int64 fails the conversion."""
    raw, out = tmp_path / "2024-01" / "trades_2024-01-31.jsonl.gz", tmp_path / "day.parquet"
    write(raw, [fill(1706659200, ALICE, BOB, "0", "11", 4_000_000, 10_000_000, fee=7)])
    trades.convert_v1_day(raw, out)
    row = pl.read_parquet(out).row(0, named=True)
    assert row["timestamp"] == 1706659200 and row["fee"] == 7
    assert (row["maker"], row["taker"], row["takerAmountFilled"]) == (ALICE, BOB, 10_000_000)
    write(raw, [fill(1706659200, ALICE, BOB, "0", "11", 2**63, 1)])
    with pytest.raises(duckdb.Error):
        trades.convert_v1_day(raw, out)


@pytest.mark.unit
def test_raw_files_are_converted_once(tmp_path: Path) -> None:
    """A new market table rebuilds every month from the converted files without converting the raw
    files again; a newer raw file is converted again."""
    paths = market_table(tmp_path)
    day = paths.raw_trades_dir / "2026-04" / "trades_2026-04-28.jsonl.gz"
    write(day, [fill(1777370000, ALICE, BOB, "0", "11", 4_000_000, 10_000_000)])
    no_refunds(paths, "2026-04")
    write_unit(paths.raw_trades_exchange_v2_dir / "2026-04", 1, 2,
               [v2_log(1777390000, CAROL, CTF_V2, 0, 12, 3_000_000, 10_000_000, 1)])  # fmt: skip
    [unit] = (paths.raw_trades_exchange_v2_dir / "2026-04").glob("*.parquet")
    converted = [paths.exchange_v1_day_file(day), paths.exchange_v2_unit_file(unit)]
    assert len(process_trades(paths)) == 1
    stamps = [f.stat().st_mtime_ns for f in converted]
    os.utime(paths.interim_markets_file, (time.time() + 10, time.time() + 10))
    assert len(process_trades(paths)) == 1
    assert [f.stat().st_mtime_ns for f in converted] == stamps
    os.utime(day, (time.time() + 20, time.time() + 20))
    assert len(process_trades(paths)) == 1
    assert converted[0].stat().st_mtime_ns > stamps[0]
    assert converted[1].stat().st_mtime_ns == stamps[1]


@pytest.mark.unit
def test_new_code_version_or_force_rebuilds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A bumped converter version converts every raw file again and rebuilds the months; a bumped
    trade-table version rebuilds the months only; `force` redoes both."""
    paths = market_table(tmp_path)
    day = paths.raw_trades_dir / "2024-01" / "trades_2024-01-31.jsonl.gz"
    write(day, [fill(1706659200, ALICE, BOB, "0", "11", 1, 1)])
    no_refunds(paths, "2024-01")
    converted = paths.exchange_v1_day_file(day)
    assert len(process_trades(paths)) == 1
    assert process_trades(paths) == []
    stamp = converted.stat().st_mtime_ns
    monkeypatch.setitem(BUILD_VERSIONS, "trades", 2)
    assert len(process_trades(paths)) == 1
    assert converted.stat().st_mtime_ns == stamp
    assert process_trades(paths) == []
    monkeypatch.setitem(BUILD_VERSIONS, "trades_exchange_v1", 2)
    assert len(process_trades(paths)) == 1
    assert converted.stat().st_mtime_ns > stamp
    assert process_trades(paths) == []
    stamp = converted.stat().st_mtime_ns
    for layer in ("trades_exchange_v1", "trades_exchange_v2", "trades"):
        start_rebuild(paths, layer, force=True)
    assert len(process_trades(paths)) == 1
    assert converted.stat().st_mtime_ns > stamp


@pytest.mark.unit
def test_interrupted_rebuild_resumes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A rebuild for a new code version that stops at a month rebuilds, on the next run, only
    the months it had not reached."""
    paths = market_table(tmp_path)
    for day in ("2024-01-31", "2024-02-01"):
        write(paths.raw_trades_dir / day[:7] / f"trades_{day}.jsonl.gz",
              [fill(1706659200, ALICE, BOB, "0", "11", 1, 1)])  # fmt: skip
    no_refunds(paths, "2024-01", "2024-02")
    assert len(process_trades(paths)) == 2
    monkeypatch.setitem(BUILD_VERSIONS, "trades", 2)
    build = trades.build_month

    def stop_at_february(days: list[Path], *args: Any) -> int:
        """build_month, failing at the February month."""
        if "2024-02" in str(days[0]):
            raise RuntimeError("killed")
        return build(days, *args)

    monkeypatch.setattr(trades, "build_month", stop_at_february)
    with pytest.raises(RuntimeError):
        process_trades(paths)
    monkeypatch.setattr(trades, "build_month", build)
    assert [f.name for f in process_trades(paths)] == ["2024-02.parquet"]
    assert process_trades(paths) == []


@pytest.mark.unit
def test_month_with_an_order_refunded_twice_is_not_written(tmp_path: Path) -> None:
    """Two refunds of one order in a transaction would duplicate its fill: the build fails and
    leaves no month file."""
    paths = market_table(tmp_path)
    write(paths.raw_trades_dir / "2024-01" / "trades_2024-01-31.jsonl.gz",
          [fill(1706659200, ALICE, CTF_EXCHANGE, "0", "11", 4_000_000, 10_000_000, fee=200)])  # fmt: skip
    refund = refund_log("0xt1706659200", f"0xo{ALICE}", 11, 50)
    write_unit(paths.raw_fee_refunds_dir / "2024-01", 1, 2, [refund, refund])
    with pytest.raises(AssertionError, match="2 rows from 1 fills"):
        process_trades(paths)
    assert not list(paths.interim_trades_dir.iterdir())
