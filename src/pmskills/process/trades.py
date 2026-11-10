"""The trade table: data/interim/trades/YYYY-MM.parquet, one row per exchange fill.

Exchange V1 fills reproduce legacy `load_trades`, `link_trades` and the taker flag of
`add_trade_columns` (pmlib/data.py in the paper's code) from the node's logs in
data/raw/trades_v1/YYYY-MM/, net of the fee refunds in data/raw/fee_refunds/YYYY-MM/; exchange V2
fills come from the node's logs in data/raw/trades_v2/YYYY-MM/. April 2026, the month of the
cutover, has both. Each raw log unit is converted once (fills.py) into interim/trades_v1|v2/, and
the month builds read those files.

Every fill is a record whose `maker` is the account and whose `taker` is the counterparty; an
account's own taker orders have an exchange contract as `taker`. A fill swaps a token for USDC
(pUSD on exchange V2): the account buys the token (direction +1) when it gives USDC. All amounts
have six decimals. Fills of tokens in no market of the market table keep null market and event
ids, so each month has exactly as many rows as its raw files.
"""

import logging
import os
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb
import polars as pl

from pmskills import ui
from pmskills.contracts import EXCHANGES_V1
from pmskills.download.logs import failed_units
from pmskills.paths import DataPaths, fs_now, is_current, sql_path, start_rebuild
from pmskills.process.fills import convert_v1_unit, convert_v2_unit, decimal_ids, refunds_sql
from pmskills.process.markets import market_tokens

log = logging.getLogger(__name__)


def stale(pairs: list[tuple[Path, Path]], since: float = 0.0) -> list[tuple[Path, Path]]:
    """The (raw, converted) pairs whose converted file is missing or older than its raw file or
    `since`."""
    return [(raw, out) for raw, out in pairs if not is_current(out, [raw], since)]


def convert_raw(
    pairs: list[tuple[Path, Path]],
    convert: Callable[[Path, Path], None],
    description: str,
    since: float = 0.0,
) -> None:
    """Run `convert(raw, out)` on each pair whose `out` is missing or older than `raw` or `since`,
    one file per thread. Raw files are parsed once here; month builds read the converted files."""
    todo = stale(pairs, since)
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
    in the typed unit files `files` (`fills.convert_v1_unit`), with a `refunds` view (`refunds_sql`) in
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
    2026-04, $2.90 in all): the fee is then negative, the cash the account received. The new module
    does not read back the fee charged: it refunds a fee it recomputes from the amounts the operator
    passes, less the operator's fee, while the exchange charges no fee at a price above 1, which a
    taker sell shows when the exchange sweeps USDC it held to the taker (15 of the 18; #67)."""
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
            taker in ({", ".join(f"'{a}'" for a in EXCHANGES_V1)}) as is_taker,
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
    """Write the trade table of the exchange V1 fills in the typed unit files `files`
    (`fills.convert_v1_unit`), net of the fee refunds in the raw log files `refund_files`, and the
    exchange V2 fills in the files `v2_files` (`fills.convert_v2_unit`) to `out`; return its number
    of rows.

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


Folders = tuple[Path | None, Path | None, Path | None]


def month_inputs(paths: DataPaths) -> dict[str, Folders]:
    """Each month with raw fills: its exchange V1, fee refund and exchange V2 folders (None if
    none). A folder counts even without units, so a month whose download fetched none is stopped
    by `failed_units` rather than built without them."""

    def folders(root: Path) -> dict[str, Path]:
        """The month folders of a raw layer, by month."""
        return {d.name: d for d in root.glob("*-*") if d.is_dir()}

    v1, refunds = folders(paths.raw_trades_v1_dir), folders(paths.raw_fee_refunds_dir)
    v2 = folders(paths.raw_trades_v2_dir)
    return {m: (v1.get(m), refunds.get(m), v2.get(m)) for m in sorted(set(v1) | set(v2))}


def check_inputs(months: dict[str, Folders]) -> None:
    """Raise ValueError for a month with exchange V1 fills and no fee refunds, or with failed or
    missing units in any of its folders."""
    for month, (v1_dir, refund_dir, v2_dir) in months.items():
        if v1_dir and not refund_dir:
            raise ValueError(f"{month}: no fee refunds; run pmskills download fee-refunds")
        sources = [
            (v1_dir, "exchange V1", "trades-v1"),
            (refund_dir, "fee refund", "fee-refunds"),
            (v2_dir, "exchange V2", "trades-v2"),
        ]
        for folder, name, command in sources:
            if folder and (failed := failed_units(folder)):
                raise ValueError(
                    f"{month}: {len(failed)} {name} units failed or missing (e.g. {failed[0]}); "
                    f"rerun pmskills download {command}"
                )


def month_units(months: dict[str, Folders]) -> dict[str, tuple[list[Path], list[Path]]]:
    """The raw exchange V1 and V2 units of each month. Listed once for conversion and months
    alike, so a unit that a download adds meanwhile waits for the next run."""

    def listing(folder: Path | None) -> list[Path]:
        """The unit files of a month folder."""
        return sorted(folder.glob("*.parquet")) if folder else []

    return {m: (listing(v1_dir), listing(v2_dir)) for m, (v1_dir, _, v2_dir) in months.items()}


def month_sources(
    paths: DataPaths, v1_units: list[Path], refund_dir: Path | None, v2_units: list[Path]
) -> tuple[list[Path], list[Path], list[Path]]:
    """The files a month's build reads, from its raw exchange V1 units, fee refund folder and raw
    exchange V2 units: the converted V1 units, the refund units (only with exchange V1 fills) and
    the converted V2 units."""
    refund_files = sorted(refund_dir.glob("*.parquet")) if v1_units and refund_dir else []
    return (
        [paths.unit_file(f) for f in v1_units],
        refund_files,
        [paths.unit_file(f) for f in v2_units],
    )


def process_trades(paths: DataPaths) -> list[Path]:
    """Build the trade table, one file per month of raw fills; return the files written.

    A month is rebuilt only when its file is missing or older than its raw files or the market
    table: new units rebuild their month only, a new market table every month. A month file is
    dated by the start of its build, so raw files written during the build count as new on the
    next run. Raises ValueError, before building, for a month with exchange V1 fills and no fee
    refunds, or with failed or missing units (`check_inputs`); so `process` refuses to start while
    a download is extending a month, whose new units count as missing.

    A layer (converted exchange V1 units, converted exchange V2 units, months) whose code version
    (`config.BUILD_VERSIONS`) changed, or that `--force` restarted, is rebuilt whole: files not
    newer than the start of that rebuild (`start_rebuild`) are rebuilt, so an interrupted rebuild
    resumes.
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
    check_inputs(months)
    units = month_units(months)
    since = {layer: start_rebuild(paths, layer) for layer in ("trades_v1", "trades_v2", "trades")}
    v1_units = [f for v1, _ in units.values() for f in v1]
    v2_units = [f for _, v2 in units.values() for f in v2]
    convert_raw(
        [(f, paths.unit_file(f)) for f in v1_units], convert_v1_unit, "V1 units", since["trades_v1"]
    )
    convert_raw(
        [(f, paths.unit_file(f)) for f in v2_units], convert_v2_unit, "V2 units", since["trades_v2"]
    )
    with ui.progress(len(months), "months") as advance:
        for month, (_, refund_dir, _) in months.items():
            out = paths.interim_trades_dir / f"{month}.parquet"
            v1_files, refund_files, v2_files = month_sources(
                paths, units[month][0], refund_dir, units[month][1]
            )
            inputs = [paths.interim_markets_file, *v1_files, *refund_files, *v2_files]
            if not is_current(out, inputs, since["trades"]):
                t0 = fs_now(paths.interim_trades_dir)
                n = build_month(v1_files, refund_files, v2_files, tokens, out)
                os.utime(out, (t0, t0))
                log.info(
                    "%s: %d fills, %d V1 units, %d V2 units", month, n, len(v1_files), len(v2_files)
                )
                written.append(out)
            advance(info=month)
    return written
