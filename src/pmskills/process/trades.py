"""The trade table: data/interim/trades/YYYY-MM.parquet, one row per exchange fill.

Exchange V1 fills reproduce legacy `load_trades`, `link_trades` and the taker flag of
`add_trade_columns` (legacy_code/skill_test/pmlib/data.py) from the subgraph files in
data/raw/trades/YYYY-MM/; exchange V2 fills come from the node's logs in
data/raw/trades_exchange_v2/YYYY-MM/. April 2026, the month of the cutover, has both.

Every fill is a record whose `maker` is the account and whose `taker` is the counterparty; an
account's own taker orders have an exchange contract as `taker`. A fill swaps a token for USDC
(pUSD on exchange V2): the account buys the token (direction +1) when it gives USDC. All amounts
have six decimals. Fills of tokens in no market of the market table keep null market and event
ids, so each month has exactly as many rows as its raw files.
"""

import logging
import os
import time
from pathlib import Path

import duckdb
import polars as pl

from pmskills import ui
from pmskills.config import CTF_EXCHANGE, NEGRISK_EXCHANGE
from pmskills.exchange_v2.contracts import EXCHANGES
from pmskills.exchange_v2.decode import decode_dir
from pmskills.exchange_v2.fetch import failed_units
from pmskills.paths import DataPaths, is_current, sql_path
from pmskills.process.markets import market_tokens

log = logging.getLogger(__name__)

# The fields read from the raw files, as DuckDB types; the rest of each record is skipped.
RAW_COLUMNS = {
    "timestamp": "VARCHAR",
    "maker": "STRUCT(id VARCHAR)",
    "taker": "STRUCT(id VARCHAR)",
    "makerAssetId": "VARCHAR",
    "takerAssetId": "VARCHAR",
    "makerAmountFilled": "VARCHAR",
    "takerAmountFilled": "VARCHAR",
}


def v1_fills_sql(files: list[Path]) -> str:
    """DuckDB query of the trade table columns, before the market join, of the exchange V1 fills
    in `files`. Amounts are cast to DOUBLE before dividing, so later sums keep full precision."""
    paths = ", ".join(sql_path(f) for f in files)
    columns = ", ".join(f"{k}: '{v}'" for k, v in RAW_COLUMNS.items())
    return f"""
        select
            to_timestamp(timestamp::bigint) as timestamp,
            maker.id as account,
            taker.id as counterparty,
            if(buy, takerAssetId, makerAssetId) as token_id,
            if(buy, 1, -1)::tinyint as direction,
            if(buy, takerAmountFilled, makerAmountFilled)::double / 1e6 as shares,
            if(buy, makerAmountFilled, takerAmountFilled)::double / 1e6 as usdc,
            taker.id in ('{CTF_EXCHANGE}', '{NEGRISK_EXCHANGE}') as is_taker
        from (
            select *, makerAssetId = '0' as buy
            from read_ndjson([{paths}], columns = {{{columns}}})
        )
    """


def exchange_v2_fills(month_dir: Path) -> pl.DataFrame:
    """The trade table columns, before the market join, of the exchange V2 fills in a month folder
    of raw logs (`exchange_v2.fetch`). The maker's order side gives the direction: a BUY (side 0)
    gives makerAmount pUSD for takerAmount tokens, a SELL the reverse."""
    columns = ["block_number", "log_index", "block_timestamp", "maker", "taker", "side",
               "maker_amount_filled", "taker_amount_filled"]  # fmt: skip
    buy = pl.col("side") == 0
    maker, taker = pl.col("maker_amount_filled"), pl.col("taker_amount_filled")
    return decode_dir(str(month_dir), columns).select(
        timestamp=pl.col("block_timestamp"),
        account=pl.col("maker"),
        counterparty=pl.col("taker"),
        token_id=pl.col("token_id"),
        direction=pl.when(buy).then(1).otherwise(-1).cast(pl.Int8),
        shares=pl.when(buy).then(taker).otherwise(maker) / 1e6,
        usdc=pl.when(buy).then(maker).otherwise(taker) / 1e6,
        is_taker=pl.col("taker").is_in(list(EXCHANGES)),
    )


def fills_sql(sources: list[str]) -> str:
    """DuckDB query of the trade table: the union of the fill queries `sources`, joined to a
    `tokens` table in scope. A fill of no shares has no price (null). Rows are in time order,
    which makes the file 8% smaller (measured on Yale)."""
    fills = " union all by name ".join(f"({q})" for q in sources)
    return f"""
        select
            timestamp, account, counterparty, token_id, direction, shares, usdc,
            usdc / nullif(shares, 0) as price, is_taker, tokens.market_id, tokens.event_id
        from ({fills}) fills left join tokens using (token_id)
        order by timestamp
    """


def build_month(files: list[Path], v2: pl.DataFrame | None, tokens: pl.DataFrame, out: Path) -> int:
    """Write the trade table of the exchange V1 fills in `files` and the exchange V2 fills `v2`
    (`exchange_v2_fills`) to `out`; return its number of rows.

    `tokens` maps each token id to its market and event id, one row per token, so the join keeps
    one row per fill. The file is written next to `out` and renamed, so a killed run leaves no
    partial month.

    DuckDB gets at most one thread per V1 file: with more threads than gzipped files its JSON
    reader is 5-18x slower (DuckDB 1.5.6, measured on Yale: 30 files in 1.8 s on 30 threads,
    33.7 s on 31).
    """
    tmp = out.with_suffix(".tmp")
    sources = [v1_fills_sql(files)] if files else []
    with duckdb.connect() as con:
        if files:
            threads = con.execute("select current_setting('threads')").fetchone()
            assert threads is not None
            con.execute(f"set threads = {min(threads[0], len(files))}")
        if v2 is not None:
            con.register("v2", v2)
            sources.append("select * from v2")
        con.register("tokens", tokens)
        n = con.execute(
            f"copy ({fills_sql(sources)}) to {sql_path(tmp)} (format parquet)"
        ).fetchone()
    tmp.rename(out)
    assert n is not None
    return n[0]


def month_inputs(paths: DataPaths) -> dict[str, tuple[list[Path], Path | None]]:
    """Each month with raw fills: its finished exchange V1 days (`.jsonl.gz`; days still
    downloading are left out until the next run) and its exchange V2 folder (None if none)."""
    v1 = {d.name: sorted(d.glob("trades_*.jsonl.gz")) for d in paths.raw_trades_dir.glob("*-*")}
    v2 = {
        d.name: d for d in paths.raw_trades_exchange_v2_dir.glob("*-*") if any(d.glob("*.parquet"))
    }
    months = sorted({m for m, files in v1.items() if files} | set(v2))
    return {m: (v1.get(m, []), v2.get(m)) for m in months}


def process_trades(paths: DataPaths) -> list[Path]:
    """Build the trade table, one file per month of raw fills; return the files written.

    A month is rebuilt only when its file is missing or older than its raw files or the market
    table: new exchange V2 units rebuild their month only, a new market table every month. A month
    file is dated by the start of its build, so raw files written during the build count as new on
    the next run. Raises ValueError, before building, for an exchange V2 month with failed units.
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
    for month, (_, v2_dir) in months.items():
        if v2_dir and (failed := failed_units(v2_dir)):
            raise ValueError(
                f"{month}: {len(failed)} exchange V2 units failed (e.g. {failed[0]}); "
                "rerun pmskills download trades-exchange-v2"
            )
    with ui.progress(len(months), "months") as advance:
        for month, (files, v2_dir) in months.items():
            out = paths.interim_trades_dir / f"{month}.parquet"
            v2_files = sorted(v2_dir.glob("*.parquet")) if v2_dir else []
            if not is_current(out, [paths.interim_markets_file, *files, *v2_files]):
                t0 = time.time()
                v2 = exchange_v2_fills(v2_dir) if v2_dir else None
                n = build_month(files, v2, tokens, out)
                os.utime(out, (t0, t0))
                log.info(
                    "%s: %d fills, %d V1 days, %d V2 units", month, n, len(files), len(v2_files)
                )
                written.append(out)
            advance(info=month)
    return written
