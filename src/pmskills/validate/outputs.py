"""Checks of the classification files, processed/classification_YYYY-MM-DD.parquet.

- outputs.files, once: one file per month-end from the sample's first to the last complete month,
  and no other, each with the published columns and types.
- outputs.rows, per file: one row per well-formed account id; no nulls; counts, taker share and p
  in range (p within its clip bounds); every class follows the rules from p, n_events and pnl.
- outputs.monotone, per pair of consecutive files: every account of a file is in the next, with no
  fewer events and fills, as markets resolved by a month-end are still resolved at the next.
- outputs.drift, per pair of consecutive files with at least DRIFT_MIN_ACCOUNTS accounts each: no
  class's share of the accounts moves by more than DRIFT_MAX_CHANGE. A legitimate move is accepted
  with `--accept outputs.drift`.
"""

from datetime import date
from pathlib import Path

import polars as pl

from pmskills.classify import CLASSES
from pmskills.config import (
    DRIFT_MAX_CHANGE,
    DRIFT_MIN_ACCOUNTS,
    MIN_EVENTS,
    P_ANTI_SKILLED,
    P_SKILLED,
    SAMPLE_START,
)
from pmskills.monthly import last_complete_month, month_ends
from pmskills.paths import DataPaths
from pmskills.validate.core import Outcome
from pmskills.validate.trades import ADDRESS

SCHEMA: dict[str, pl.DataType] = {
    "account_id": pl.String(),
    "n": pl.Int64(),
    "n_events": pl.UInt32(),
    "taker_share": pl.Float64(),
    "pnl": pl.Float64(),
    "fees": pl.Float64(),
    "p": pl.Float64(),
    "class": pl.Enum(CLASSES),
}


def files(paths: DataPaths) -> list[Path]:
    """The classification files, in date order."""
    return sorted(paths.processed_dir.glob("classification_*.parquet"))


def file_date(f: Path) -> date:
    """The month-end of a classification file."""
    return date.fromisoformat(f.stem.split("_")[1])


def all_scope(paths: DataPaths) -> dict[str, list[Path]]:
    """outputs.files has one scope, `all`, which reads the classification files and the listing
    of the trade table (which sets the last complete month)."""
    return {"all": [*files(paths), *sorted(paths.interim_trades_dir.glob("*.parquet"))]}


def file_scopes(paths: DataPaths) -> dict[str, list[Path]]:
    """Every classification file, by month-end."""
    return {f"{file_date(f)}": [f] for f in files(paths)}


def pair_scopes(paths: DataPaths) -> dict[str, list[Path]]:
    """Every pair of consecutive classification files, `<earlier>..<later>`."""
    fs = files(paths)
    return {f"{file_date(a)}..{file_date(b)}": [a, b] for a, b in zip(fs, fs[1:], strict=False)}


def check_files(paths: DataPaths, scope: str) -> Outcome:
    """outputs.files."""
    present = {file_date(f): f for f in files(paths)}
    want = month_ends(SAMPLE_START, last_complete_month(paths))
    problems = [f"no file for {d}" for d in want if d not in present]
    problems += [
        f"a file for {d}, which is not a complete month-end" for d in present if d not in want
    ]
    for f in sorted(present.values()):
        schema = dict(pl.read_parquet_schema(f))
        if schema != SCHEMA:
            problems.append(f"{f.name}: columns {schema}")
    observed = {"files": len(present), "expected": len(want)}
    if problems:
        return Outcome(
            False, f"{len(problems)} problems in {len(present)} files", observed, problems
        )
    return Outcome(
        True, f"{len(want)} files, {want[0]} to {want[-1]}, columns as published", observed
    )


def class_rule() -> pl.Expr:
    """The class each row should have, from p, n_events and pnl."""
    tested = pl.col("n_events") >= MIN_EVENTS
    return (
        pl.when(tested & (pl.col("p") < float(P_SKILLED)))
        .then(pl.lit("skilled"))
        .when(tested & (pl.col("p") > float(P_ANTI_SKILLED)))
        .then(pl.lit("anti-skilled"))
        .when(pl.col("pnl") > 0)
        .then(pl.lit("lucky"))
        .otherwise(pl.lit("unlucky"))
    )


def row_rules() -> dict[str, pl.Expr]:
    """For each rule of outputs.rows, the expression of the rows that break it."""
    lo = 0.5 ** (pl.col("n_events").cast(pl.Float64) + 1)
    return {
        "null": pl.any_horizontal(pl.all().is_null()),
        "duplicate_account": pl.col("account_id").is_duplicated(),
        "bad_account_id": ~pl.col("account_id").str.contains(ADDRESS),
        "bad_counts": (pl.col("n_events") < 1) | (pl.col("n") < pl.col("n_events")),
        "taker_share_out_of_range": (pl.col("taker_share") < 0) | (pl.col("taker_share") > 1),
        "p_out_of_bounds": (pl.col("p") < lo) | (pl.col("p") > 1 - lo),
        "non_finite": ~pl.all_horizontal(pl.col("pnl", "fees", "p").is_finite()),
        "wrong_class": pl.col("class").cast(pl.String) != class_rule(),
    }


def check_rows(paths: DataPaths, scope: str) -> Outcome:
    """outputs.rows on one file."""
    df = pl.read_parquet(paths.classification_file(date.fromisoformat(scope)))
    rules = row_rules()
    flags = df.select(**{k: e.fill_null(True) for k, e in rules.items()})
    counts = {k: int(flags[k].sum()) for k in rules}
    bad = {k: v for k, v in counts.items() if v}
    observed = {"accounts": df.height, **counts}
    if not bad:
        return Outcome(True, f"{df.height:,} accounts, every row by the rules", observed)
    first = next(iter(bad))
    sample = df.filter(flags[first]).head(3)
    examples = [f"{k}: {v:,} rows" for k, v in bad.items()] + [
        f"{first}: {row}" for row in sample.iter_rows(named=True)
    ]
    return Outcome(
        False, f"{sum(bad.values()):,} rule breaks in {df.height:,} rows", observed, examples
    )


def pair(paths: DataPaths, scope: str, columns: list[str]) -> tuple[pl.DataFrame, pl.DataFrame]:
    """`columns` of the two files of an `<earlier>..<later>` scope."""
    a, b = (paths.classification_file(date.fromisoformat(d)) for d in scope.split(".."))
    return pl.read_parquet(a, columns=columns), pl.read_parquet(b, columns=columns)


def check_monotone(paths: DataPaths, scope: str) -> Outcome:
    """outputs.monotone on one pair of files."""
    before, after = pair(paths, scope, ["account_id", "n", "n_events"])
    joined = before.join(after, on="account_id", how="left", suffix="_next")
    gone = joined.filter(pl.col("n_next").is_null())
    fewer = joined.filter(
        (pl.col("n_events_next") < pl.col("n_events")) | (pl.col("n_next") < pl.col("n"))
    )
    observed = {"accounts": before.height, "next_accounts": after.height, "missing_next": gone.height,
                "fewer_next": fewer.height}  # fmt: skip
    if gone.height or fewer.height:
        examples = [f"not in the next file: {a}" for a in gone["account_id"].sort().head(5)] + [
            f"fewer events or fills next: {a}" for a in fewer["account_id"].sort().head(5)
        ]  # sorted, as the join's order is not fixed and an accepted failure compares examples
        return Outcome(False, f"{gone.height:,} accounts gone, {fewer.height:,} with fewer events or fills",
                       observed, examples)  # fmt: skip
    return Outcome(
        True,
        f"{before.height:,} accounts all kept, {after.height - before.height:+,} new",
        observed,
    )


def check_drift(paths: DataPaths, scope: str) -> Outcome:
    """outputs.drift on one pair of files."""
    before, after = pair(paths, scope, ["class"])
    if min(before.height, after.height) < DRIFT_MIN_ACCOUNTS:
        return Outcome(True, f"fewer than {DRIFT_MIN_ACCOUNTS:,} accounts: not compared")

    def shares(df: pl.DataFrame) -> dict[str, float]:
        """Each class's share of the accounts."""
        counts = dict(df["class"].cast(pl.String).value_counts().iter_rows())
        return {c: counts.get(c, 0) / df.height for c in CLASSES}

    s0, s1 = shares(before), shares(after)
    moves = {c: s1[c] - s0[c] for c in CLASSES}
    worst = max(moves, key=lambda c: abs(moves[c]))
    observed = {"before": s0, "after": s1, "max_change": abs(moves[worst])}
    detail = (
        f"largest move {worst} {s0[worst]:.2%} -> {s1[worst]:.2%} "
        f"({moves[worst] * 100:+.2f} pp, limit {DRIFT_MAX_CHANGE * 100:.0f} pp)"
    )
    return Outcome(abs(moves[worst]) <= DRIFT_MAX_CHANGE, detail, observed)
