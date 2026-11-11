"""Checks of the raw log downloads (download/logs.py): raw/trades_v1, raw/trades_v2, raw/fee_refunds.

- raw.units, per month folder: the units tile the folder's range (_range.json) and each has an "ok"
  manifest record; no file is off the grid; each file has the manifest's row count and SHA-256.
- raw.logs, per month folder: every log is of the source's event and contracts, in its unit's
  blocks, well-formed and not removed, and no (transaction, log index) repeats. A null field breaks
  every rule it is in, but `removed`, which a node may leave out of a log that was not removed.
- raw.months, once: each layer has every month it should, exchange V2 fills up to the current
  month from its second day (a month's first unit can take an hour; a node download that stopped
  fails), each month starts on the block after the previous
  one ends (so every month but the last is whole), and a month that two layers both have covers
  the same blocks in both, but for the latest month, which may still be growing.

These compare the files with the manifest the downloader wrote; that the node returned every log
is for the chain checks (polygon_node/validation/), which move into `validate --deep` (#66).
"""

import json
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb

from pmskills.config import SAMPLE_START, TRADES_V1_LAST_DAY, TRADES_V2_FIRST_MONTH
from pmskills.contracts import (
    DATA_WORDS_V1,
    DATA_WORDS_V2,
    EXCHANGES_V1,
    EXCHANGES_V2,
    FEE_REFUNDED,
    FEE_REFUNDED_OLD,
    ORDER_FILLED_V1,
    ORDER_FILLED_V2,
)
from pmskills.download.logs import failed_units, latest_records, next_month, off_grid, sha256, units
from pmskills.paths import DataPaths, sql_path
from pmskills.validate.core import Outcome

# Each raw layer: its topics, its contracts (None: any), and the topic count and data length of
# its logs (None: not fixed).
LAYERS: dict[str, tuple[list[str], list[str] | None, int | None, int | None]] = {
    "trades_v1": ([ORDER_FILLED_V1], list(EXCHANGES_V1), 4, 2 + 64 * len(DATA_WORDS_V1)),
    "trades_v2": ([ORDER_FILLED_V2], list(EXCHANGES_V2), 4, 2 + 64 * len(DATA_WORDS_V2)),
    "fee_refunds": ([FEE_REFUNDED, FEE_REFUNDED_OLD], None, None, None),
}
HASH_WORKERS = 16


def layer_dir(paths: DataPaths, layer: str) -> Path:
    """The raw folder of `layer`."""
    return {
        "trades_v1": paths.raw_trades_v1_dir,
        "trades_v2": paths.raw_trades_v2_dir,
        "fee_refunds": paths.raw_fee_refunds_dir,
    }[layer]


def month_dirs(paths: DataPaths, layer: str) -> dict[str, Path]:
    """The month folders of a raw layer, by month (YYYY-MM)."""
    return {d.name: d for d in sorted(layer_dir(paths, layer).glob("*-*")) if d.is_dir()}


def month_scopes(paths: DataPaths) -> dict[str, list[Path]]:
    """Every raw month folder as a scope, `layer/YYYY-MM`, with all its files."""
    return {
        f"{layer}/{month}": sorted(d.iterdir())
        for layer in LAYERS
        for month, d in month_dirs(paths, layer).items()
    }


def folder(paths: DataPaths, scope: str) -> Path:
    """The month folder of a `layer/YYYY-MM` scope."""
    layer, month = scope.split("/")
    return layer_dir(paths, layer) / month


def parquet_rows(files: Sequence[Path]) -> dict[Path, int]:
    """The rows of each Parquet file, from the footers, in one DuckDB query (a Polars query per
    file took 30 ms a file, the footers 2 ms)."""
    if not files:
        return {}
    with duckdb.connect() as con:
        rows = con.execute(
            "select file_name, num_rows from parquet_file_metadata("
            f"[{', '.join(map(sql_path, files))}])"
        ).fetchall()
    return {Path(name): n for name, n in rows}


def check_units(paths: DataPaths, scope: str) -> Outcome:
    """raw.units on one month folder."""
    d = folder(paths, scope)
    try:
        missing = failed_units(d)
    except ValueError as e:
        return Outcome(False, str(e))
    rng = json.loads((d / "_range.json").read_text())
    grid = units(rng["first"], rng["last"], rng["unit"])
    files = {f.name for f in d.glob("*.parquet")}
    stray = off_grid(files, grid)
    records = latest_records(d)
    names = sorted(files - set(stray) - set(missing))
    rows = parquet_rows([d / n for n in names])

    def verify(name: str) -> str | None:
        """Why a unit file disagrees with its manifest record, or None."""
        rec, f = records[name], d / name
        if rows[f] != rec["logs"]:
            return f"{name}: {rows[f]} rows, the manifest says {rec['logs']}"
        if sha256(str(f)) != rec["sha256"]:
            return f"{name}: SHA-256 differs from the manifest's"
        return None

    with ThreadPoolExecutor(HASH_WORKERS) as pool:
        bad = [x for x in pool.map(verify, names) if x]
    problems = (
        [f"{n}: missing or not ok in the manifest" for n in missing]
        + [f"{n}: not a unit of the folder's grid" for n in stray]
        + bad
    )
    logs = sum(records[n]["logs"] for n in files - set(stray) if n in records and n not in missing)
    observed = {"units": len(grid), "first": rng["first"], "last": rng["last"], "logs": logs,
                "missing": len(missing), "off_grid": len(stray), "mismatched": len(bad)}  # fmt: skip
    if problems:
        return Outcome(False, f"{len(problems)} of {len(grid)} units are bad", observed, problems)
    detail = f"{len(grid):,} units tile blocks {rng['first']:,}-{rng['last']:,}, {logs:,} logs"
    return Outcome(True, detail, observed)


def rule(predicate: str) -> str:
    """SQL counting the logs that break a rule, `predicate` true; a null (a field the node left
    out) breaks it too."""
    return f"count(*) filter (where coalesce({predicate}, true))"


def logs_sql(files: list[Path], layer: str) -> str:
    """DuckDB query of one row of counts over the raw unit files `files` of `layer`: logs, and
    logs that break each rule of raw.logs (0 when the rule does not apply)."""
    topics, addresses, n_topics, data_len = LAYERS[layer]
    quoted = ", ".join(f"'{t}'" for t in topics)
    hex64 = "'^0x[0-9a-f]{64}$'"
    return f"""
        with logs as (
            select *,
                ('0x' || substr(blockNumber, 3))::bigint as block,
                regexp_extract(filename, '(\\d{{10}})_(\\d{{10}})\\.parquet$', 1)::bigint as unit_first,
                regexp_extract(filename, '(\\d{{10}})_(\\d{{10}})\\.parquet$', 2)::bigint as unit_last
            from read_parquet([{", ".join(sql_path(f) for f in files)}], filename = true)
        )
        select
            count(*) as logs,
            {rule(f"topics[1] not in ({quoted})")} as wrong_event,
            {
        rule(f"address not in ({', '.join(repr(a) for a in addresses)})") if addresses else "0"
    }
                as wrong_contract,
            {rule(f"len(topics) <> {n_topics}") if n_topics else "0"} as wrong_topics,
            {rule(f"length(data) <> {data_len}") if data_len else "0"} as wrong_data,
            {rule("block < unit_first or block > unit_last")} as outside_unit,
            count(*) filter (where coalesce(removed, false)) as removed,
            {
        rule(
            f"not regexp_matches(transactionHash, {hex64}) "
            f"or not regexp_matches(blockHash, {hex64}) "
            "or not regexp_matches(logIndex, '^0x[0-9a-f]+$')"
        )
    } as malformed,
            count(*) - count(distinct (transactionHash, logIndex)) as duplicates
        from logs
    """


def check_logs(paths: DataPaths, scope: str) -> Outcome:
    """raw.logs on one month folder."""
    layer = scope.split("/")[0]
    files = sorted(folder(paths, scope).glob("*.parquet"))
    if not files:
        return Outcome(False, "no unit files")
    with duckdb.connect() as con:
        row = con.execute(logs_sql(files, layer)).pl().row(0, named=True)
    bad = {k: v for k, v in row.items() if k != "logs" and v}
    if bad:
        examples = [f"{k}: {v:,} logs" for k, v in bad.items()]
        return Outcome(
            False, f"{sum(bad.values()):,} of {row['logs']:,} logs break a rule", row, examples
        )
    return Outcome(
        True, f"{row['logs']:,} logs: right event and contracts, in their units, unique", row
    )


def this_month() -> date:
    """The first day of the UTC month of a day ago: the latest month whose first unit must be in."""
    return (datetime.now(UTC) - timedelta(days=1)).date().replace(day=1)


def now_month() -> date:
    """The first day of the current UTC month: on its first day its folder may already exist (the
    download makes it once a whole unit is final), though this_month() does not require it yet."""
    return datetime.now(UTC).date().replace(day=1)


def expected_months(layer: str) -> list[str]:
    """The months `layer` should have: exchange V1 fills and fee refunds from the sample start to
    the cutover, exchange V2 fills from the cutover month to the current month."""
    first = SAMPLE_START if layer != "trades_v2" else TRADES_V2_FIRST_MONTH
    last = TRADES_V1_LAST_DAY.replace(day=1) if layer != "trades_v2" else this_month()
    months, m = [], first.replace(day=1)
    while m <= last:
        months.append(f"{m:%Y-%m}")
        m = next_month(m)
    return months


def range_scopes(paths: DataPaths) -> dict[str, list[Path]]:
    """raw.months has one scope, named by the current month, so its PASS is not kept into the next
    month; it reads the layer and month folders (a folder added or removed changes their times)
    and every month folder's _range.json."""
    dirs = [d for layer in LAYERS for d in month_dirs(paths, layer).values()]
    layers = [layer_dir(paths, layer) for layer in LAYERS]
    ranges = [d / "_range.json" for d in dirs]
    inputs = [*[d for d in layers if d.exists()], *dirs, *[f for f in ranges if f.exists()]]
    return {f"to {this_month():%Y-%m}": inputs}


def check_months(paths: DataPaths, scope: str) -> Outcome:
    """raw.months."""
    problems: list[str] = []
    ranges: dict[str, dict[str, tuple[int, int]]] = {}
    for layer in LAYERS:
        dirs = month_dirs(paths, layer)
        want = expected_months(layer)
        allowed = {*want, f"{now_month():%Y-%m}"} if layer == "trades_v2" else set(want)
        problems += [f"{layer}: no month {m}" for m in want if m not in dirs]
        problems += [f"{layer}: month {m} is outside its months" for m in dirs if m not in allowed]
        ranges[layer] = {}
        for month, d in dirs.items():
            if not (d / "_range.json").exists():
                problems.append(f"{layer}/{month}: no _range.json")
                continue
            r = json.loads((d / "_range.json").read_text())
            ranges[layer][month] = (r["first"], r["last"])
        months = sorted(ranges[layer])
        for a, b in zip(months, months[1:], strict=False):
            if ranges[layer][b][0] != ranges[layer][a][1] + 1:
                problems.append(
                    f"{layer}: {a} ends at block {ranges[layer][a][1]:,}, "
                    f"{b} starts at {ranges[layer][b][0]:,}"
                )
    all_months = sorted({m for r in ranges.values() for m in r})
    for month in all_months[:-1]:  # the latest month may still be growing in one layer
        spans = {layer: r[month] for layer, r in ranges.items() if month in r}
        if len(set(spans.values())) > 1:
            problems.append(f"{month}: the layers cover different blocks: {spans}")
    n = sum(len(r) for r in ranges.values())
    observed = {layer: len(r) for layer, r in ranges.items()}
    if problems:
        return Outcome(False, f"{len(problems)} problems in {n} month folders", observed, problems)
    return Outcome(True, f"{n} month folders, each month starting where the last ended", observed)
