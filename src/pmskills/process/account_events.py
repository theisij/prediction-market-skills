"""The account-event table: data/interim/account_events.parquet, one row per account and event.

Reproduces the maker PnL of legacy `link_trades` and `account_event_table`
(legacy_code/skill_test/pmlib/data.py) from the trade and market tables. A fill's PnL is
`direction × shares × (payoff − price)` and the event's PnL is the sum over the account's fills.
Each fill's PnL is rounded to 1 / PNL_SCALE dollars and summed as an integer, so the sum does not
depend on the order DuckDB adds in, which varies between builds; this replaces legacy `zero_small`.
The table keeps the exact sum, `pnl_nano`, an Int64 in 1 / PNL_SCALE dollars.

Unlike legacy, which dropped open markets, an event's PnL is null until every market of the
event in the market table has resolved; `resolved_at` is when the last one did, and decides which
output files the event enters. The table holds the number of taker fills rather than the taker
share, so account-level shares are exact sums.

With a month-end `last`, the table is that of the paper's sample ending then (legacy `load_markets`,
`load_trades`, `restrict_markets`), written to its own file: markets closed by `last`, fills up to
`last`, and the events of those markets only. An event resolves on its markets in the sample, so it
can enter before all its markets have resolved, unlike in the classification file of that date.
"""

from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import duckdb
import polars as pl

from pmskills.config import PNL_SCALE
from pmskills.paths import DataPaths, sql_path
from pmskills.process.markets import market_tokens


def event_resolution(markets: pl.LazyFrame) -> pl.LazyFrame:
    """One row per event of the market table: the closing time of its last market, null while any
    market of the event has no payoff."""
    resolved = pl.col("payoff_first").is_not_null() & pl.col("payoff_second").is_not_null()
    return (
        markets.filter(pl.col("event_id").is_not_null())
        .group_by("event_id")
        .agg(resolved_at=pl.when(resolved.all()).then(pl.col("closed_at").max()))
    )


def account_events_sql(files: list[Path]) -> str:
    """DuckDB query of the account-event table of the trade files `files`, with a `tokens` table
    (token id, event id, payoff) and an `events` table (`event_resolution`) in scope.

    The event id comes from `tokens`, not from the trade files, so a market table rebuilt after
    the trade table cannot leave the two out of step. The PnL is set to null explicitly for open
    events, as `sum` skips the null payoffs of open markets. A fill of no shares has no price and
    adds 0 to the PnL. Rows are sorted by account and event.
    """
    paths = ", ".join(sql_path(f) for f in files)
    return f"""
        with ae as (
            select
                account,
                event_id,
                sum(
                    if(shares = 0, 0, round(direction * shares * (payoff - price) * {PNL_SCALE})::bigint)
                ) as pnl_nano,
                count(*) as n_trades,
                count_if(is_taker)::bigint as n_taker,  -- HUGEINT, written to parquet as DOUBLE
                sum(round(usdc * 1e6)::bigint)::double / 1e6 as volume  -- exact: USDC has 6 decimals
            from (
                select account, token_id, direction, shares, price, usdc, is_taker
                from read_parquet([{paths}])
            ) join tokens using (token_id)
            group by account, event_id
        )
        select
            account,
            event_id,
            if(resolved_at is null, null, pnl_nano)::bigint as pnl_nano,  -- the sum is a HUGEINT
            n_trades,
            n_taker,
            volume,
            resolved_at
        from ae left join events using (event_id)
        order by account, event_id
    """


def lookup_tables(markets: pl.LazyFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The `tokens` (token, market and event id, payoff) and `events` (`event_resolution`) tables
    of `account_events_sql`, from the market table `markets`."""
    tokens, events = pl.collect_all(
        [
            market_tokens(markets)
            .filter(pl.col("event_id").is_not_null())
            .select("token_id", "market_id", "event_id", "payoff"),
            event_resolution(markets),
        ]
    )
    assert tokens["token_id"].is_unique().all(), "a token id maps to several markets"
    return tokens, events


def sample(markets: pl.LazyFrame, files: list[Path], last: date) -> tuple[pl.LazyFrame, list[Path]]:
    """The markets closed by the end of month-end `last` and the monthly trade files up to it."""
    end = datetime.combine(last + timedelta(days=1), time(), tzinfo=UTC)
    return (
        markets.filter(pl.col("closed_at") < end),
        [f for f in files if f.stem <= f"{last:%Y-%m}"],
    )


def process_account_events(paths: DataPaths, last: date | None = None) -> Path:
    """Build the account-event table from the trade and market tables and write it; return its path.

    With `last`, build that of the sample ending at month-end `last` (`sample`) and write it to its
    own file. The file is written next to its final path and renamed, so a killed run leaves no
    partial table.
    """
    markets = pl.scan_parquet(paths.interim_markets_file)
    files = sorted(paths.interim_trades_dir.glob("*.parquet"))
    out = paths.interim_account_events_file
    if last is not None:
        markets, files = sample(markets, files, last)
        out = paths.account_events_file(last)
    if not files:
        up_to = f" up to {last}" if last is not None else ""
        raise FileNotFoundError(f"no trade table files{up_to} in {paths.interim_trades_dir}")
    tokens, events = lookup_tables(markets)
    tmp = out.with_suffix(".tmp")
    with duckdb.connect() as con:
        con.register("tokens", tokens)
        con.register("events", events)
        con.execute(f"copy ({account_events_sql(files)}) to {sql_path(tmp)} (format parquet)")
    tmp.rename(out)
    return out
