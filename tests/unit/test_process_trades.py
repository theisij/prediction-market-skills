"""Tests for pmskills.process.trades, on hand-written node logs."""

import json
import os
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from pmskills.config import BUILD_VERSIONS
from pmskills.contracts import (
    EXCHANGE_V3,
    EXCHANGES_V1,
    FEE_REFUNDED,
    FEE_REFUNDED_OLD,
    ORDER_FILLED_V1,
    ORDER_FILLED_V2,
)
from pmskills.download.logs import RAW_SCHEMA, unit_name
from pmskills.paths import DataPaths, start_rebuild
from pmskills.process import trades
from pmskills.process.trades import (
    month_inputs,
    month_sources,
    month_units,
    process_trades,
    stale,
)

# Accounts are whole 20-byte addresses, as the node's topics hold them.
ALICE, BOB, CAROL, DAVE = ("0x" + h * 20 for h in ("a1", "b0", "ca", "da"))
CTF_V1, NEGRISK_V1 = EXCHANGES_V1
CTF_V2 = "0xe111180000d2663c0091e4f400237545b87b996b"


def topic(account: str) -> str:
    """An address as an indexed topic: 32 bytes, left-padded."""
    return "0x" + account[2:].zfill(64)


def tx(ts: int) -> str:
    """The transaction hash of the test fills at time `ts`."""
    return f"0xt{ts}"


def order_hash(maker: str) -> str:
    """The order hash of `maker`'s test fills."""
    return f"0xo{maker}"


def v1_log(ts: int, maker: str, taker: str, maker_asset: int, taker_asset: int, maker_amt: int,
           taker_amt: int, fee: int = 0, order: str | None = None) -> dict[str, Any]:  # fmt: skip
    """An exchange V1 OrderFilled log as the node returns it, in transaction `tx(ts)` with order
    hash `order` (default `order_hash(maker)`); asset 0 is USDC, amounts in millionths."""
    words = [maker_asset, taker_asset, maker_amt, taker_amt, fee]
    return {
        "address": CTF_V1, "blockNumber": hex(ts), "blockHash": "0x" + "00" * 32,
        "blockTimestamp": hex(ts), "transactionHash": tx(ts), "transactionIndex": "0x0",
        "logIndex": "0x0", "removed": False,
        "topics": [ORDER_FILLED_V1, order or order_hash(maker), topic(maker), topic(taker)],
        "data": "0x" + "".join(f"{w:064x}" for w in words),
    }  # fmt: skip


def v1_month(paths: DataPaths, month: str, logs: list[dict[str, Any]]) -> Path:
    """A month of exchange V1 logs as one raw unit; return the unit file."""
    write_unit(paths.raw_trades_v1_dir / month, 1, 2, logs)
    return paths.raw_trades_v1_dir / month / unit_name(1, 2)


def market_table(base: Path) -> DataPaths:
    """A data folder whose market table has market 1 (event 10) with tokens 11 and 12 and position
    ids 1011 and 1012."""
    paths = DataPaths(base)
    paths.interim_dir.mkdir(parents=True)
    pl.DataFrame(
        {
            "market_id": [1],
            "event_id": [10],
            "token_first": ["11"],
            "token_second": ["12"],
            "position_first": ["1011"],
            "position_second": ["1012"],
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
        "topics": [ORDER_FILLED_V2, "0x" + "00" * 32, topic(maker), topic(taker)],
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
        "data": "0x" + "0" * 64 + topic(to)[2:] + f"{asset:064x}{refund:064x}",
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
    an unknown token 99, one of them of no shares. The data folder's name has a quote, which must
    not break the SQL."""
    paths = market_table(tmp_path / "it's data")
    v1_month(
        paths,
        "2024-01",
        [
            # Alice buys 10 shares of token 11 at 0.40 from Bob's resting order: her taker order.
            v1_log(1706659200, ALICE, CTF_V1, 0, 11, 4_000_000, 10_000_000),
            v1_log(1706659200, BOB, ALICE, 11, 0, 10_000_000, 4_000_000),
        ],
    )
    v1_month(
        paths,
        "2024-02",
        # Bob sells 5 shares of token 12 at 0.25 with a NegRisk taker order; a fill in token 99;
        # Alice pays 1 USDC for no shares of token 11.
        [
            v1_log(1706745600, BOB, NEGRISK_V1, 12, 0, 5_000_000, 1_250_000),
            v1_log(1706745601, ALICE, BOB, 0, 99, 1_000_000, 2_000_000),
            v1_log(1706745602, ALICE, BOB, 0, 11, 1_000_000, 0),
        ],
    )
    no_refunds(paths, "2024-01", "2024-02")
    files = process_trades(paths)
    assert [f.name for f in files] == ["2024-01.parquet", "2024-02.parquet"]
    assert all(pl.read_parquet(f)["timestamp"].is_sorted() for f in files)
    return pl.read_parquet(files).sort("timestamp", "account")


@pytest.mark.unit
def test_one_row_per_fill(table: pl.DataFrame) -> None:
    """Every fill is a row, unknown tokens included."""
    assert table.height == 5


@pytest.mark.unit
def test_direction_amounts_and_price(table: pl.DataFrame) -> None:
    """Direction, shares, USDC and price come from which asset is USDC, in whole units; a fill of
    no shares has no price."""
    cols = ["account", "counterparty", "token_id", "direction", "shares", "usdc", "price"]
    assert table.select(cols).rows() == [
        (ALICE, CTF_V1, "11", 1, 10.0, 4.0, 0.4),
        (BOB, ALICE, "11", -1, 10.0, 4.0, 0.4),
        (BOB, NEGRISK_V1, "12", -1, 5.0, 1.25, 0.25),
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
def test_fills_on_either_id_link_to_the_market(tmp_path: Path) -> None:
    """A fill on a market's position id gets its ids, like a fill on its clob token id."""
    paths = market_table(tmp_path)
    write_unit(
        paths.raw_trades_v2_dir / "2026-05",
        1,
        2,
        [
            v2_log(1777600000, CAROL, DAVE, 0, 11, 1, 1, 0),
            v2_log(1777600001, CAROL, DAVE, 0, 1012, 1, 1, 0, contract=EXCHANGE_V3),
        ],
    )
    [out] = process_trades(paths)
    assert pl.read_parquet(out).select("token_id", "market_id", "event_id").rows() == [
        ("11", 1, 10),
        ("1012", 1, 10),
    ]


@pytest.mark.unit
def test_cutover_month_has_both_exchanges(tmp_path: Path) -> None:
    """The month of the cutover holds the exchange V1 and exchange V2 fills, in time order;
    exchange V2 rows take direction and amounts from the maker's side and are taker orders when
    their taker is an exchange V2 contract."""
    paths = market_table(tmp_path)
    v1_month(paths, "2026-04", [v1_log(1777370000, ALICE, BOB, 0, 11, 4_000_000, 10_000_000)])
    no_refunds(paths, "2026-04")
    write_unit(
        paths.raw_trades_v2_dir / "2026-04",
        1,
        2,
        [
            # Carol buys 10 shares of token 12 for 3 pUSD with a taker order; Dave sells them.
            v2_log(1777390000, CAROL, CTF_V2, 0, 12, 3_000_000, 10_000_000, 1),
            v2_log(1777390000, DAVE, CAROL, 1, 12, 10_000_000, 3_000_000, 2),
        ],
    )
    write_unit(
        paths.raw_trades_v2_dir / "2026-05",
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
    for month in ("2024-01", "2024-02"):
        feb = v1_month(paths, month, [v1_log(1706659200, ALICE, BOB, 0, 11, 1, 1)])
    no_refunds(paths, "2024-01", "2024-02")
    assert len(process_trades(paths)) == 2
    assert process_trades(paths) == []
    os.utime(feb, (time.time() + 10, time.time() + 10))
    assert [f.name for f in process_trades(paths)] == ["2024-02.parquet"]
    os.utime(paths.interim_markets_file, (time.time() + 20, time.time() + 20))
    assert len(process_trades(paths)) == 2


@pytest.mark.unit
def test_month_with_failed_units_is_not_built(tmp_path: Path) -> None:
    """A month whose latest record for an exchange V1 or V2 unit is a failure stops the build."""
    paths = market_table(tmp_path)
    april = paths.raw_trades_v2_dir / "2026-04"
    write_unit(april, 1, 2, [v2_log(1777390000, CAROL, DAVE, 0, 12, 1, 1, 0)])
    write_unit(april, 3, 4, [], status="failed")
    with pytest.raises(ValueError, match="2026-04: 1 exchange V2 units failed"):
        process_trades(paths)
    assert not paths.interim_trades_dir.joinpath("2026-04.parquet").exists()
    write_unit(april, 3, 4, [v2_log(1777390001, CAROL, DAVE, 0, 12, 1, 1, 0)])
    assert len(process_trades(paths)) == 1
    v1_month(paths, "2024-01", [])
    no_refunds(paths, "2024-01")
    write_unit(paths.raw_trades_v1_dir / "2024-01", 3, 4, [], status="failed")
    with pytest.raises(ValueError, match="2024-01: 1 exchange V1 units failed"):
        process_trades(paths)


@pytest.mark.unit
def test_file_written_during_a_build_rebuilds_its_month(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A raw unit that lands while its month is being built is taken up by the next run."""
    paths = market_table(tmp_path)
    v1_month(paths, "2024-01", [v1_log(1706572800, ALICE, BOB, 0, 11, 1, 1)])
    no_refunds(paths, "2024-01")
    build = trades.build_month

    def build_while_downloading(*args: Any) -> int:
        """build_month, with a download adding a unit meanwhile."""
        logs = [v1_log(1706659200, ALICE, BOB, 0, 11, 1, 1)]
        write_unit(paths.raw_trades_v1_dir / "2024-01", 3, 4, logs)
        return build(*args)

    monkeypatch.setattr(trades, "build_month", build_while_downloading)
    [out] = process_trades(paths)
    assert pl.read_parquet(out).height == 1
    monkeypatch.setattr(trades, "build_month", build)
    assert process_trades(paths) == [out]
    assert pl.read_parquet(out).height == 2
    assert process_trades(paths) == []


@pytest.mark.unit
def test_month_inputs_and_units(tmp_path: Path) -> None:
    """Each month with an exchange V1 or V2 folder is a month, even one whose units all failed, so
    `failed_units` can stop it; its fee refund folder comes with it, and refunds alone make no
    month. A month's units are its parquet files."""
    paths = DataPaths(tmp_path)
    v1_month(paths, "2024-01", [])
    write_unit(paths.raw_trades_v1_dir / "2024-02", 1, 2, [], status="failed")
    no_refunds(paths, "2024-01", "2024-03")
    write_unit(paths.raw_trades_v2_dir / "2026-04", 1, 2, [])
    v1, v2, refunds = paths.raw_trades_v1_dir, paths.raw_trades_v2_dir, paths.raw_fee_refunds_dir
    months = month_inputs(paths)
    assert months == {
        "2024-01": (v1 / "2024-01", refunds / "2024-01", None),
        "2024-02": (v1 / "2024-02", None, None),
        "2026-04": (None, None, v2 / "2026-04"),
    }
    assert month_units(months) == {
        "2024-01": ([v1 / "2024-01" / unit_name(1, 2)], []),
        "2024-02": ([], []),
        "2026-04": ([], [v2 / "2026-04" / unit_name(1, 2)]),
    }


@pytest.mark.unit
def test_month_sources_are_the_converted_files(tmp_path: Path) -> None:
    """A month's build reads its converted units, under interim/ at their raw path, and its refund
    units only with exchange V1 units."""
    paths = DataPaths(tmp_path)
    v1_unit = paths.raw_trades_v1_dir / "2024-01" / unit_name(1, 2)
    v2_unit = paths.raw_trades_v2_dir / "2026-04" / unit_name(1, 2)
    refunds = paths.raw_fee_refunds_dir / "2024-01"
    write_unit(refunds, 1, 2, [])
    assert month_sources(paths, [v1_unit], refunds, [v2_unit]) == (
        [paths.interim_trades_v1_dir / "2024-01" / unit_name(1, 2)],
        [refunds / unit_name(1, 2)],
        [paths.interim_trades_v2_dir / "2026-04" / unit_name(1, 2)],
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
    april = paths.raw_trades_v2_dir / "2026-04"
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
    v1_month(
        paths,
        "2024-01",
        [
            # Alice buys 10 shares at 0.40 and is charged 0.2 shares, 0.05 of them refunded; Bob
            # sells them and is charged 0.1 USDC, refunded in another transaction only.
            v1_log(1706659200, ALICE, CTF_V1, 0, 11, 4_000_000, 10_000_000, fee=200_000),
            v1_log(1706659200, BOB, ALICE, 11, 0, 10_000_000, 4_000_000, fee=100_000),
            v1_log(1706659201, ALICE, BOB, 0, 11, 1_000_000, 0, fee=100_000),
            # Carol buys 10 shares at 0.5 in two orders charged 0.3 and 0.1 shares; the old module
            # refunds her 0.2 shares, split 0.15 and 0.05.
            v1_log(1706659202, CAROL, ALICE, 0, 12, 2_500_000, 5_000_000, 300_000, "0xo1"),
            v1_log(1706659202, CAROL, ALICE, 0, 12, 2_500_000, 5_000_000, 100_000, "0xo2"),
        ],
    )
    write_unit(
        paths.raw_fee_refunds_dir / "2024-01",
        1,
        2,
        [
            refund_log(tx(1706659200), order_hash(ALICE), 11, 50_000),
            refund_log(tx(1), order_hash(BOB), 0, 30_000),
            old_refund_log(tx(1706659202), CAROL, 12, 200_000),
            old_refund_log(tx(1706659202), CAROL, 0, 999_000),  # USDC: matches no fee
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
        [refund_log(tx(1706659200), order_hash(ALICE), 11, 50_000)],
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
    v1_month(paths, "2024-01", [v1_log(1706659202, CAROL, ALICE, 0, 12, 2_500_000, 5_000_000)])
    write_unit(
        paths.raw_fee_refunds_dir / "2024-01",
        1,
        2,
        [old_refund_log(tx(1706659202), CAROL, 12, 100_000)],
    )
    [out] = process_trades(paths)
    assert pl.read_parquet(out)["fee"].to_list() == [0.0]


@pytest.mark.unit
def test_exchange_v1_month_needs_fee_refunds(tmp_path: Path) -> None:
    """A month of exchange V1 fills with no fee refund folder, or with a failed refund unit, stops
    the build, so fees are never left gross."""
    paths = market_table(tmp_path)
    v1_month(paths, "2024-01", [v1_log(1706659200, ALICE, BOB, 0, 11, 1, 1)])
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
        paths.raw_trades_v2_dir / "2026-05",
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
def test_raw_files_are_converted_once(tmp_path: Path) -> None:
    """A new market table rebuilds every month from the converted files without converting the raw
    files again; a newer raw file is converted again."""
    paths = market_table(tmp_path)
    v1_unit = v1_month(
        paths, "2026-04", [v1_log(1777370000, ALICE, BOB, 0, 11, 4_000_000, 10_000_000)]
    )
    no_refunds(paths, "2026-04")
    write_unit(paths.raw_trades_v2_dir / "2026-04", 1, 2,
               [v2_log(1777390000, CAROL, CTF_V2, 0, 12, 3_000_000, 10_000_000, 1)])  # fmt: skip
    v2_unit = paths.raw_trades_v2_dir / "2026-04" / unit_name(1, 2)
    converted = [paths.unit_file(v1_unit), paths.unit_file(v2_unit)]
    assert len(process_trades(paths)) == 1
    stamps = [f.stat().st_mtime_ns for f in converted]
    os.utime(paths.interim_markets_file, (time.time() + 10, time.time() + 10))
    assert len(process_trades(paths)) == 1
    assert [f.stat().st_mtime_ns for f in converted] == stamps
    os.utime(v1_unit, (time.time() + 20, time.time() + 20))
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
    unit = v1_month(paths, "2024-01", [v1_log(1706659200, ALICE, BOB, 0, 11, 1, 1)])
    no_refunds(paths, "2024-01")
    converted = paths.unit_file(unit)
    assert len(process_trades(paths)) == 1
    assert process_trades(paths) == []
    stamp = converted.stat().st_mtime_ns
    monkeypatch.setitem(BUILD_VERSIONS, "trades", 2)
    assert len(process_trades(paths)) == 1
    assert converted.stat().st_mtime_ns == stamp
    assert process_trades(paths) == []
    monkeypatch.setitem(BUILD_VERSIONS, "trades_v1", 2)
    assert len(process_trades(paths)) == 1
    assert converted.stat().st_mtime_ns > stamp
    assert process_trades(paths) == []
    stamp = converted.stat().st_mtime_ns
    for layer in ("trades_v1", "trades_v2", "trades"):
        start_rebuild(paths, layer, force=True)
    assert len(process_trades(paths)) == 1
    assert converted.stat().st_mtime_ns > stamp


@pytest.mark.unit
def test_interrupted_rebuild_resumes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A rebuild for a new code version that stops at a month rebuilds, on the next run, only
    the months it had not reached."""
    paths = market_table(tmp_path)
    for month in ("2024-01", "2024-02"):
        v1_month(paths, month, [v1_log(1706659200, ALICE, BOB, 0, 11, 1, 1)])
    no_refunds(paths, "2024-01", "2024-02")
    assert len(process_trades(paths)) == 2
    monkeypatch.setitem(BUILD_VERSIONS, "trades", 2)
    build = trades.build_month

    def stop_at_february(files: list[Path], *args: Any) -> int:
        """build_month, failing at the February month."""
        if "2024-02" in str(files[0]):
            raise RuntimeError("killed")
        return build(files, *args)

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
    v1_month(
        paths, "2024-01", [v1_log(1706659200, ALICE, CTF_V1, 0, 11, 4_000_000, 10_000_000, fee=200)]
    )
    refund = refund_log(tx(1706659200), order_hash(ALICE), 11, 50)
    write_unit(paths.raw_fee_refunds_dir / "2024-01", 1, 2, [refund, refund])
    with pytest.raises(AssertionError, match="2 rows from 1 fills"):
        process_trades(paths)
    assert not list(paths.interim_trades_dir.iterdir())
