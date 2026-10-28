"""The account-event table: data/interim/account_events.parquet, one row per account, event and
month in which some of the event's markets resolved.

Reproduces the maker PnL of legacy `link_trades` and `account_event_table`
(legacy_code/skill_test/pmlib/data.py) from the trade and market tables. A fill's PnL is
`direction × shares × (payoff − price)` and a row's PnL is the sum over the account's fills in the
event's markets that resolved in that month. Each fill's PnL is rounded to 1 / PNL_SCALE dollars and
summed as an integer, so the sum does not depend on the order DuckDB adds in, which varies between
builds; this replaces legacy `zero_small`. The table keeps the exact sum, `pnl_nano`, an Int64 in
1 / PNL_SCALE dollars. `fee_nano`, the fees the account paid on those fills (the trade table's
`fee`), is summed the same way.

An event counts on its markets resolved by a date, as in the paper's sample (legacy `load_markets`
drops the markets not closed by its cutoff, #32): the file of month-end M takes the rows with
`resolved_at` by M, so an event enters on the markets resolved by then and its PnL grows as more of
them resolve. A market resolves when it closes with both payoffs known; fills in markets not yet
resolved form one more row per account and event, with null `resolved_at` and PnL. The table holds
the number of taker fills rather than the taker share, so account-level shares are exact sums.

With a month-end `last`, the table is that of the paper's sample ending then (legacy `load_markets`,
`load_trades`, `restrict_markets`), written to its own file: markets closed by `last`, fills up to
`last`, and the events of those markets only. Its rows are those of the full table with
`resolved_at` by `last`, up to fills after `last`.
"""

from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import duckdb
import polars as pl

from pmskills.config import PNL_SCALE
from pmskills.paths import DataPaths, sql_path
from pmskills.process.markets import market_tokens


def account_events_sql(files: list[Path]) -> str:
    """DuckDB query of the account-event table of the trade files `files`, with a `tokens` table
    (`token_table`) in scope.

    The event id comes from `tokens`, not from the trade files, so a market table rebuilt after
    the trade table cannot leave the two out of step. The PnL is set to null explicitly for the
    row of unresolved markets, as one token of a market can have a payoff without the other. A fill
    of no shares has no price and adds 0 to the PnL. Rows are sorted by account, event and month.
    """
    paths = ", ".join(sql_path(f) for f in files)
    return f"""
        select
            account,
            event_id,
            if(month is null, null, sum(
                if(shares = 0, 0, round(direction * shares * (payoff - price) * {PNL_SCALE})::bigint)
            ))::bigint as pnl_nano,  -- the sum is a HUGEINT
            count(*) as n_trades,
            count_if(is_taker)::bigint as n_taker,  -- HUGEINT, written to parquet as DOUBLE
            sum(round(usdc * 1e6)::bigint)::double / 1e6 as volume,  -- exact: USDC has 6 decimals
            sum(round(fee * {PNL_SCALE})::bigint)::bigint as fee_nano,
            max(resolved_at) as resolved_at
        from (
            select account, token_id, direction, shares, price, usdc, is_taker, fee
            from read_parquet([{paths}])
        ) join tokens using (token_id)
        group by account, event_id, month
        order by account, event_id, month
    """


def token_table(markets: pl.LazyFrame) -> pl.DataFrame:
    """One row per token of a market in an event, from the market table `markets`: token, market
    and event id, payoff, the market's `resolved_at`, its closing time once both payoffs are known
    (else null), and `month`, the UTC month of `resolved_at`."""
    resolved = pl.col("payoff_first").is_not_null() & pl.col("payoff_second").is_not_null()
    tokens = (
        market_tokens(markets.with_columns(resolved_at=pl.when(resolved).then(pl.col("closed_at"))))
        .filter(pl.col("event_id").is_not_null())
        .select(
            "token_id",
            "market_id",
            "event_id",
            "payoff",
            "resolved_at",
            month=pl.col("resolved_at").dt.truncate("1mo"),
        )
        .collect()
    )
    assert tokens["token_id"].is_unique().all(), "a token id maps to several markets"
    return tokens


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
    tokens = token_table(markets)
    tmp = out.with_suffix(".tmp")
    with duckdb.connect() as con:
        con.register("tokens", tokens)
        con.execute(f"copy ({account_events_sql(files)}) to {sql_path(tmp)} (format parquet)")
    tmp.rename(out)
    return out
