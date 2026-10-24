"""The trade table: data/interim/trades/YYYY-MM.parquet, one row per exchange V1 fill.

Reproduces legacy `load_trades`, `link_trades` and the taker flag of `add_trade_columns`
(legacy_code/skill_test/pmlib/data.py) from the subgraph files in data/raw/trades/YYYY-MM/.

Every fill is a record whose `maker` is the account and whose `taker` is the counterparty; an
account's own taker orders have an exchange contract as `taker`. A fill swaps a token for USDC
(asset id "0"): the account buys the token (direction +1) when it gives USDC. Both amounts have
six decimals. Fills of tokens in no market of the market table keep null market and event ids,
so each month has exactly as many rows as its raw files.
"""

import logging
from pathlib import Path

import duckdb
import polars as pl

from pmskills import ui
from pmskills.config import CTF_EXCHANGE, NEGRISK_EXCHANGE
from pmskills.paths import DataPaths, sql_path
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


def fills_sql(files: list[Path]) -> str:
    """DuckDB query of the trade table columns of `files`, joined to a `tokens` table in scope.

    Amounts are cast to DOUBLE before dividing, so later sums keep full precision. A fill of no
    shares has no price (null). Rows are in time order, which makes the file 8% smaller (measured
    on Yale).
    """
    paths = ", ".join(sql_path(f) for f in files)
    columns = ", ".join(f"{k}: '{v}'" for k, v in RAW_COLUMNS.items())
    return f"""
        with raw as (
            select *, makerAssetId = '0' as buy
            from read_ndjson([{paths}], columns = {{{columns}}})
        ), fills as (
            select
                to_timestamp(timestamp::bigint) as timestamp,
                maker.id as account,
                taker.id as counterparty,
                if(buy, takerAssetId, makerAssetId) as token_id,
                if(buy, 1, -1)::tinyint as direction,
                if(buy, takerAmountFilled, makerAmountFilled)::double / 1e6 as shares,
                if(buy, makerAmountFilled, takerAmountFilled)::double / 1e6 as usdc,
                usdc / nullif(shares, 0) as price,
                taker.id in ('{CTF_EXCHANGE}', '{NEGRISK_EXCHANGE}') as is_taker
            from raw
        )
        select fills.*, tokens.market_id, tokens.event_id
        from fills left join tokens using (token_id)
        order by timestamp
    """


def build_month(files: list[Path], tokens: pl.DataFrame, out: Path) -> int:
    """Write the trade table of the fills in `files` to `out`; return its number of rows.

    `tokens` maps each token id to its market and event id, one row per token, so the join keeps
    one row per fill. The file is written next to `out` and renamed, so a killed run leaves no
    partial month.

    DuckDB gets at most one thread per file: with more threads than gzipped files its JSON reader
    is 5-18x slower (DuckDB 1.5.6, measured on Yale: 30 files in 1.8 s on 30 threads, 33.7 s on 31).
    """
    tmp = out.with_suffix(".tmp")
    with duckdb.connect() as con:
        threads = con.execute("select current_setting('threads')").fetchone()
        assert threads is not None
        con.execute(f"set threads = {min(threads[0], len(files))}")
        con.register("tokens", tokens)
        n = con.execute(f"copy ({fills_sql(files)}) to {sql_path(tmp)} (format parquet)").fetchone()
    tmp.rename(out)
    assert n is not None
    return n[0]


def process_trades(paths: DataPaths) -> list[Path]:
    """Build the trade table, one file per month of raw fills; return the files written.

    A month is built from its finished days (`.jsonl.gz`); days still downloading are left out
    until the next run.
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
    months = sorted(paths.raw_trades_dir.iterdir())
    with ui.progress(len(months), "months") as advance:
        for month in months:
            files = sorted(month.glob("trades_*.jsonl.gz"))
            if files:
                out = paths.interim_trades_dir / f"{month.name}.parquet"
                n = build_month(files, tokens, out)
                log.info("%s: %d fills from %d days", month.name, n, len(files))
                written.append(out)
            advance(info=month.name)
    return written
