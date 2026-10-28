"""The trade table: data/interim/trades/YYYY-MM.parquet, one row per exchange fill.

Exchange V1 fills reproduce legacy `load_trades`, `link_trades` and the taker flag of
`add_trade_columns` (legacy_code/skill_test/pmlib/data.py) from the subgraph files in
data/raw/trades/YYYY-MM/, net of the fee refunds in data/raw/fee_refunds/YYYY-MM/; exchange V2
fills come from the node's logs in data/raw/trades_exchange_v2/YYYY-MM/. April 2026, the month of
the cutover, has both.

Every fill is a record whose `maker` is the account and whose `taker` is the counterparty; an
account's own taker orders have an exchange contract as `taker`. A fill swaps a token for USDC
(pUSD on exchange V2): the account buys the token (direction +1) when it gives USDC. All amounts
have six decimals. Fills of tokens in no market of the market table keep null market and event
ids, so each month has exactly as many rows as its raw files.
"""

import logging
import os
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb
import polars as pl

from pmskills import ui
from pmskills.config import CTF_EXCHANGE, NEGRISK_EXCHANGE
from pmskills.exchange_v2.contracts import EXCHANGE_V3, EXCHANGES, PARLAY_MODULE
from pmskills.exchange_v2.decode import decimal_ids, decode, finish, refunds_sql
from pmskills.exchange_v2.fetch import failed_units
from pmskills.paths import DataPaths, is_current, outdated, record_version, sql_path
from pmskills.process.markets import market_tokens

log = logging.getLogger(__name__)

# The fields read from the raw exchange V1 files, as DuckDB types; the rest of each record is
# skipped.
RAW_COLUMNS = {
    "timestamp": "VARCHAR",
    "maker": "STRUCT(id VARCHAR)",
    "taker": "STRUCT(id VARCHAR)",
    "makerAssetId": "VARCHAR",
    "takerAssetId": "VARCHAR",
    "makerAmountFilled": "VARCHAR",
    "takerAmountFilled": "VARCHAR",
    "fee": "VARCHAR",
    "transactionHash": "VARCHAR",
    "orderHash": "VARCHAR",
}


def v1_day_sql(raw: Path) -> str:
    """DuckDB query of the `RAW_COLUMNS` of one raw exchange V1 day file, typed: the account ids
    out of their records, the timestamp, amounts and fee as BIGINT (a value beyond it fails the
    cast)."""
    columns = ", ".join(f"{k}: '{v}'" for k, v in RAW_COLUMNS.items())
    return f"""
        select
            timestamp::bigint as timestamp, maker.id as maker, taker.id as taker,
            makerAssetId, takerAssetId, makerAmountFilled::bigint as makerAmountFilled,
            takerAmountFilled::bigint as takerAmountFilled, fee::bigint as fee,
            transactionHash, orderHash
        from read_ndjson({sql_path(raw)}, columns = {{{columns}}})
    """


def convert_v1_day(raw: Path, out: Path) -> None:
    """Write the typed fields (`v1_day_sql`) of the raw exchange V1 day file `raw` to `out`,
    through a file renamed into place. One DuckDB thread: a gzipped file is read by one thread,
    and the days run in parallel."""
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(".tmp")
    with duckdb.connect(config={"threads": 1}) as con:
        con.execute(
            f"copy ({v1_day_sql(raw)}) to {sql_path(tmp)} (format parquet, compression zstd)"
        )
    tmp.rename(out)


def convert_v2_unit(raw: Path, out: Path) -> None:
    """Write the exchange V2 fills (`exchange_v2_fills`) of the raw log unit `raw` to `out`,
    through a file renamed into place."""
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(".tmp")
    exchange_v2_fills(raw).write_parquet(tmp)
    tmp.rename(out)


def stale(pairs: list[tuple[Path, Path]]) -> list[tuple[Path, Path]]:
    """The (raw, converted) pairs whose converted file is missing or older than its raw file."""
    return [(raw, out) for raw, out in pairs if not is_current(out, [raw])]


def convert_raw(
    pairs: list[tuple[Path, Path]],
    convert: Callable[[Path, Path], None],
    description: str,
    force: bool = False,
) -> None:
    """Run `convert(raw, out)` on each pair whose `out` is missing or older than `raw`, or on
    every pair if `force`, one file per thread. Raw files are parsed once here; month builds read
    the converted files."""
    todo = pairs if force else stale(pairs)
    with duckdb.connect() as con:
        threads = con.execute("select current_setting('threads')").fetchone()
    assert threads is not None

    def run(pair: tuple[Path, Path]) -> str:
        """Convert one file; return its name."""
        convert(*pair)
        return pair[0].name

    with ui.progress(len(todo), description) as advance, ThreadPoolExecutor(threads[0]) as pool:
        for name in pool.map(run, todo):
            advance(info=name)


def v1_fills_sql(files: list[Path], old: bool) -> str:
    """DuckDB query of the trade table columns, before the market join, of the exchange V1 fills
    in the typed day files `files` (`convert_v1_day`), with a `refunds` view (`refunds_sql`) in
    scope and, if `old`, an `old_refunds` table of the old module's refunds with decimal
    `asset_id`s. Amounts are cast to DOUBLE before dividing, so later sums keep full precision.

    The exchange charges an order's fee in what it receives: tokens on a buy, valued here at the
    fill price, USDC on a sell. A fee module refunds the part above the operator's fee in the same
    asset and transaction, so the fee paid is the charged fee less the refund: the new module's
    refund of the order, or the old module's refund of the account and asset, which has no order
    hash and is split over the account's fills in that asset in proportion to their fees (left out
    when those fees are all 0, which no month has: there is nothing to split by). That split reads
    the fills twice, which makes DuckDB keep a copy of the month in memory, so it is left out of
    months with no old refunds. A refund can exceed the charged fee (18 taker sells in 2026-02 to
    2026-04, $2.90 in all): the fee is then negative, the cash the account received."""
    paths = ", ".join(sql_path(f) for f in files)
    old_cte = """, old as (
            select r.transaction_hash, r.account, r.asset_id, any_value(r.refund) / nullif(sum(charged), 0)
                as share
            from (
                select transaction_hash, account, asset_id, sum(refund) as refund
                from old_refunds group by all
            ) r join fills f
                on f.transactionHash = r.transaction_hash and f.account = r.account
                and f.fee_asset = r.asset_id
            group by all
        )"""
    old_join = """left join old
            on old.transaction_hash = f.transactionHash and old.account = f.account
            and old.asset_id = f.fee_asset"""
    return f"""
        with fills as (
            select
                *, maker as account, makerAssetId = '0' as buy,
                if(buy, takerAssetId, '0') as fee_asset, fee::double as charged
            from read_parquet([{paths}])
        ){old_cte if old else ""}
        select
            to_timestamp(timestamp) as timestamp,
            f.account,
            taker as counterparty,
            if(buy, takerAssetId, makerAssetId) as token_id,
            if(buy, 1, -1)::tinyint as direction,
            if(buy, takerAmountFilled, makerAmountFilled)::double / 1e6 as shares,
            if(buy, makerAmountFilled, takerAmountFilled)::double / 1e6 as usdc,
            taker in ('{CTF_EXCHANGE}', '{NEGRISK_EXCHANGE}') as is_taker,
            coalesce(
                (charged - coalesce(new.refund, 0){" - coalesce(charged * old.share, 0)" if old else ""})
                / 1e6 * if(buy, makerAmountFilled::double / nullif(takerAmountFilled::double, 0), 1),
                0
            ) as fee
        from fills f
        left join (
            select transaction_hash, order_hash, refund from refunds where order_hash is not null
        ) new on new.transaction_hash = f.transactionHash and new.order_hash = f.orderHash
        {old_join if old else ""}
    """


def exchange_v2_fills(raw: Path) -> pl.DataFrame:
    """The trade table columns, before the market join, of the exchange V2 fills in a raw log unit
    (`exchange_v2.fetch`), in block order. The maker's order side gives the direction: a BUY
    (side 0) gives makerAmount pUSD for takerAmount tokens, a SELL the reverse. The fee, set at
    match time, is pUSD on top of the amounts. ExchangeV3 parlay fills are left out (#40)."""
    columns = ["block_number", "log_index", "block_timestamp", "maker", "taker", "side",
               "maker_amount_filled", "taker_amount_filled", "fee"]  # fmt: skip
    parlay = (pl.col("contract") == EXCHANGE_V3) & pl.col("token_id_hex").str.starts_with(
        PARLAY_MODULE
    )
    buy = pl.col("side") == 0
    maker, taker = pl.col("maker_amount_filled"), pl.col("taker_amount_filled")
    rows = decode(pl.scan_parquet(raw)).filter(~parlay)
    return finish(rows.select(*columns, "token_id_hex", "_overflow").collect()).select(
        timestamp=pl.col("block_timestamp"),
        account=pl.col("maker"),
        counterparty=pl.col("taker"),
        token_id=pl.col("token_id"),
        direction=pl.when(buy).then(1).otherwise(-1).cast(pl.Int8),
        shares=pl.when(buy).then(taker).otherwise(maker) / 1e6,
        usdc=pl.when(buy).then(maker).otherwise(taker) / 1e6,
        is_taker=pl.col("taker").is_in(list(EXCHANGES)),
        fee=pl.col("fee") / 1e6,
    )


def fills_sql(sources: list[str]) -> str:
    """DuckDB query of the trade table: the union of the fill queries `sources`, joined to a
    `tokens` table in scope. A fill of no shares has no price (null). Rows are in time order,
    which makes the file 8% smaller (measured on Yale)."""
    fills = " union all by name ".join(f"({q})" for q in sources)
    return f"""
        select
            timestamp, account, counterparty, token_id, direction, shares, usdc,
            usdc / nullif(shares, 0) as price, is_taker, fee, tokens.market_id, tokens.event_id
        from ({fills}) fills left join tokens using (token_id)
        order by timestamp
    """


def build_month(
    files: list[Path],
    refund_files: list[Path],
    v2_files: list[Path],
    tokens: pl.DataFrame,
    out: Path,
) -> int:
    """Write the trade table of the exchange V1 fills in the typed day files `files`
    (`convert_v1_day`), net of the fee refunds in the raw log files `refund_files`, and the
    exchange V2 fills in the files `v2_files` (`convert_v2_unit`) to `out`; return its number of
    rows.

    Every input is a Parquet file, so DuckDB streams the month through the joins and the sort.
    `tokens` maps each token id to its market and event id, one row per token, so the join keeps
    one row per fill. The file is written next to `out` and renamed, so a killed run leaves no
    partial month. Raises AssertionError if the joins change the number of fills, as an order
    with several refunds in a transaction would.
    """
    tmp = out.with_suffix(".tmp")
    sources = []
    with duckdb.connect() as con:
        # every join here has the small table on the right; keep it the build side, as DuckDB
        # can misjudge the sizes and build its hash tables on the fills (peak memory 9.8 -> 5.6 GB
        # on 10M synthetic fills with 7M refunds read from gzipped JSON)
        con.execute("set disabled_optimizers = 'build_side_probe_side'")
        inputs = [*files, *v2_files]
        expected = con.execute(
            f"select count(*) from read_parquet([{', '.join(sql_path(f) for f in inputs)}])"
        ).fetchone()
        if files:
            con.execute(f"create view refunds as {refunds_sql(refund_files)}")
            old = con.execute(
                "select transaction_hash, account, asset_hex, refund from refunds "
                "where order_hash is null"
            ).pl()
            old = old.with_columns(asset_id=decimal_ids(old["asset_hex"])).drop("asset_hex")
            con.register("old_refunds", old)
            sources.append(v1_fills_sql(files, old=old.height > 0))
        if v2_files:
            sources.append(f"select * from read_parquet([{', '.join(map(sql_path, v2_files))}])")
        con.register("tokens", tokens)
        n = con.execute(
            f"copy ({fills_sql(sources)}) to {sql_path(tmp)} (format parquet)"
        ).fetchone()
    assert n is not None and expected is not None
    if n[0] != expected[0]:
        tmp.unlink()
        raise AssertionError(f"{out.name}: {n[0]} rows from {expected[0]} fills")
    tmp.rename(out)
    return n[0]


def month_inputs(paths: DataPaths) -> dict[str, tuple[list[Path], Path | None, Path | None]]:
    """Each month with raw fills: its finished exchange V1 days (`.jsonl.gz`; days still
    downloading are left out until the next run), its fee refund folder and its exchange V2 folder
    (None if none). A folder counts even without units, so a month whose download fetched none
    is stopped by `failed_units` rather than built without them."""
    v1 = {d.name: sorted(d.glob("trades_*.jsonl.gz")) for d in paths.raw_trades_dir.glob("*-*")}
    refunds = {d.name: d for d in paths.raw_fee_refunds_dir.glob("*-*") if d.is_dir()}
    v2 = {d.name: d for d in paths.raw_trades_exchange_v2_dir.glob("*-*") if d.is_dir()}
    months = sorted({m for m, files in v1.items() if files} | set(v2))
    return {m: (v1.get(m, []), refunds.get(m), v2.get(m)) for m in months}


def month_sources(
    paths: DataPaths, files: list[Path], refund_dir: Path | None, v2_units: list[Path]
) -> tuple[list[Path], list[Path], list[Path]]:
    """The files a month's build reads, from its raw exchange V1 days `files`, fee refund folder
    and raw exchange V2 units: the converted days, the refund units (only with exchange V1 days)
    and the converted units."""
    days = [paths.exchange_v1_day_file(f) for f in files]
    refund_files = sorted(refund_dir.glob("*.parquet")) if files and refund_dir else []
    return days, refund_files, [paths.exchange_v2_unit_file(f) for f in v2_units]


def process_trades(paths: DataPaths, force: bool = False) -> list[Path]:
    """Build the trade table, one file per month of raw fills; return the files written.

    A month is rebuilt only when its file is missing or older than its raw files or the market
    table: new exchange V2 units rebuild their month only, a new market table every month. A month
    file is dated by the start of its build, so raw files written during the build count as new on
    the next run. Raises ValueError, before building, for a month with exchange V1 fills and no
    fee refunds, or with failed or missing exchange V2 or refund units; so `process` refuses to
    start while a download is extending a month, whose new units count as missing.

    A layer (converted exchange V1 days, converted exchange V2 units, months) built by another
    version of its code (`config.BUILD_VERSIONS`) is rebuilt whole, as is every layer with
    `force`; its version is recorded once it is complete.
    """
    tokens = (
        market_tokens(pl.scan_parquet(paths.interim_markets_file))
        .select("token_id", "market_id", "event_id")
        .drop_nulls("token_id")
        .collect()
    )
    assert tokens["token_id"].is_unique().all(), "a token id maps to several markets"
    paths.interim_trades_dir.mkdir(parents=True, exist_ok=True)
    written = []
    months = month_inputs(paths)
    for month, (files, refund_dir, v2_dir) in months.items():
        if files and not refund_dir:
            raise ValueError(f"{month}: no fee refunds; run pmskills download fee-refunds")
        sources = [
            (refund_dir, "fee refund", "fee-refunds"),
            (v2_dir, "exchange V2", "trades-exchange-v2"),
        ]
        for folder, name, command in sources:
            if folder and (failed := failed_units(folder)):
                raise ValueError(
                    f"{month}: {len(failed)} {name} units failed or missing (e.g. {failed[0]}); "
                    f"rerun pmskills download {command}"
                )
    v1_days = [f for files, _, _ in months.values() for f in files]
    # One listing of the exchange V2 units for conversion and months alike, so a unit that a
    # download started after the check above adds meanwhile waits for the next run.
    v2_units = {m: sorted(d.glob("*.parquet")) if d else [] for m, (_, _, d) in months.items()}
    redo = {
        layer: force or outdated(paths, layer)
        for layer in ("trades_exchange_v1", "trades_exchange_v2", "trades")
    }
    convert_raw(
        [(f, paths.exchange_v1_day_file(f)) for f in v1_days],
        convert_v1_day,
        "V1 days",
        redo["trades_exchange_v1"],
    )
    record_version(paths, "trades_exchange_v1")
    convert_raw(
        [(f, paths.exchange_v2_unit_file(f)) for fs in v2_units.values() for f in fs],
        convert_v2_unit,
        "V2 units",
        redo["trades_exchange_v2"],
    )
    record_version(paths, "trades_exchange_v2")
    with ui.progress(len(months), "months") as advance:
        for month, (files, refund_dir, _) in months.items():
            out = paths.interim_trades_dir / f"{month}.parquet"
            days, refund_files, units = month_sources(paths, files, refund_dir, v2_units[month])
            inputs = [paths.interim_markets_file, *days, *refund_files, *units]
            if redo["trades"] or not is_current(out, inputs):
                t0 = time.time()
                n = build_month(days, refund_files, units, tokens, out)
                os.utime(out, (t0, t0))
                log.info("%s: %d fills, %d V1 days, %d V2 units", month, n, len(days), len(units))
                written.append(out)
            advance(info=month)
    record_version(paths, "trades")
    return written
