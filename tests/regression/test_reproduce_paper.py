"""The pipeline reproduces the paper's classification on the paper's sample (issue #11).

The paper's sample (legacy `load_markets`, `load_trades`, `restrict_markets`): markets created
from 2023-01-01 and closed before 2026-01-01, their fills from 2023-01-01 to 2025-12-31, and the
events of those markets only. The reference files are the paper's full-sample p-values and classes
(`account_pvalue_account_event.parquet`, `account_class_account_event_nevents10.parquet`), in the
folder named by PMSKILLS_REFERENCE_DIR; the interim tables come from PMSKILLS_DATA_DIR or `data/`.
Without both, the tests are skipped.

The reference files key accounts by the legacy integer ids, whose mapping to wallet addresses is
not kept, so accounts are matched by their first and last trade second, or by their counts of
trades, events and markets and PnL in cents, keeping only one-to-one pairs. That pairs 93% of the
accounts with at least 10 events.

What differs, and why (Yale, 2026-10-22):
- The sample is about 1% larger (211,959 markets against 210,322): the market table is a later
  download of the Gamma API than the paper's. About 5% of the matched accounts have other counts
  or PnL as a result.
- The draws differ (#7), so p-values differ by simulation noise: correlation 0.998 and mean
  |Δp| 0.012 on accounts with the same data, and 98.4% keep their class; 94% of those that
  switch have a paper p-value within 2 standard errors (of the difference of two p-values) of
  0.05 or 0.95. Accounts at p = 0 or 1 differ by a draw or two.
- PnLs are summed exactly (nano-dollars), so ties between the actual and a random PnL are
  counted where float sums missed them; the paper's legacy zero rule set near-zero sums to 0.
- There is no market-maker class: the paper's market makers are compared on their own p-value
  and PnL, as the paper's other accounts.
"""

import os
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import polars as pl
import pytest

from pmskills.classify import classify
from pmskills.config import MIN_EVENTS, N_DRAWS, PNL_SCALE
from pmskills.paths import DEFAULT_DATA_DIR, DataPaths
from pmskills.process.account_events import account_events_sql, event_resolution
from pmskills.process.markets import market_tokens
from pmskills.skill import skill_test

pytestmark = pytest.mark.regression

PAPER_END = datetime(2026, 1, 1, tzinfo=UTC)
PAPER_LAST_MONTH = "2025-12"
# Legacy 01_sample check 6.1.
PAPER_SAMPLE = {
    "markets": 210_322,
    "events": 98_906,
    "accounts": 1_721_649,
    "account-events": 33_204_645,
}
CLASS_FILE = "account_class_account_event_nevents10.parquet"
PVALUE_FILE = "account_pvalue_account_event.parquet"
COUNTS = ["num_trades", "num_events", "num_markets"]


def paper_sample(paths: DataPaths) -> tuple[pl.DataFrame, pl.DataFrame, int]:
    """The account-event table of the paper's sample, one row per account with its number of
    events, trades and markets, PnL and first and last trade second, and the number of markets
    traded."""
    markets = pl.scan_parquet(paths.interim_markets_file).filter(pl.col("closed_at") < PAPER_END)
    tokens, events = pl.collect_all(
        [
            market_tokens(markets)
            .filter(pl.col("event_id").is_not_null())
            .select("token_id", "event_id", "payoff", "market_id"),
            event_resolution(markets),
        ]
    )
    files = [
        f for f in sorted(paths.interim_trades_dir.glob("*.parquet")) if f.stem <= PAPER_LAST_MONTH
    ]
    listed = ", ".join(f"'{f.as_posix()}'" for f in files)
    fills = f"read_parquet([{listed}]) join tokens t"
    with duckdb.connect() as con:
        con.register("tokens", tokens)
        con.register("events", events)
        account_events = con.execute(account_events_sql(files)).pl()
        times = con.execute(
            f"""select account, count(distinct t.market_id) as num_markets,
                epoch(min(timestamp))::bigint as first_s, epoch(max(timestamp))::bigint as last_s
            from {fills} using (token_id) group by account"""
        ).pl()
        (n_markets,) = con.execute(
            f"select count(distinct t.market_id) from {fills} using (token_id)"
        ).fetchone() or (0,)
    accounts = (
        account_events.group_by("account")
        .agg(
            num_events=pl.len(),
            num_trades=pl.col("n_trades").sum(),
            pnl=pl.col("pnl_nano").sum() / PNL_SCALE,
        )
        .join(times, on="account")
    )
    return account_events, accounts, n_markets


def reference(ref_dir: Path) -> pl.DataFrame:
    """The paper's accounts: counts, PnL, first and last trade second, the counts of the test,
    the p-value and the class without the market-maker class, from the p-value and the PnL."""
    pvalues = pl.read_parquet(ref_dir / PVALUE_FILE, columns=["maker", "gt", "eq", "midp"])
    big = pl.col("num_events") >= MIN_EVENTS
    return (
        pl.read_parquet(
            ref_dir / CLASS_FILE,
            columns=["maker", *COUNTS, "total_pnl", "datetime_firsttrade", "datetime_lasttrade"],
        )
        .join(pvalues, on="maker")
        .select(
            "maker",
            *COUNTS,
            pnl=pl.col("total_pnl"),
            first_s=pl.col("datetime_firsttrade").dt.epoch("s"),
            last_s=pl.col("datetime_lasttrade").dt.epoch("s"),
            gt="gt",
            eq="eq",
            p="midp",
            cls=pl.when(big & (pl.col("midp") < 0.05))
            .then(pl.lit("skilled"))
            .when(big & (pl.col("midp") > 0.95))
            .then(pl.lit("anti-skilled"))
            .when(pl.col("total_pnl") > 0)
            .then(pl.lit("lucky"))
            .otherwise(pl.lit("unlucky")),
        )
    )


def match(accounts: pl.DataFrame, ref: pl.DataFrame) -> pl.DataFrame:
    """Pairs of `account` and legacy `maker` with the same first and last trade second, or the
    same counts and PnL in cents, each key unique on both sides; only one-to-one pairs are kept."""

    def keyed(df: pl.DataFrame) -> pl.DataFrame:
        return df.with_columns(
            *(pl.col(c).cast(pl.Int64) for c in COUNTS),
            cents=(pl.col("pnl") * 100).round().cast(pl.Int64),
        )

    new, old = keyed(accounts), keyed(ref)
    pairs = pl.concat(
        [
            new.filter(pl.len().over(key) == 1)
            .join(old.filter(pl.len().over(key) == 1), on=key)
            .select("account", "maker")
            for key in (["first_s", "last_s"], [*COUNTS, "cents"])
        ]
    ).unique()
    return pairs.filter((pl.len().over("account") == 1) & (pl.len().over("maker") == 1))


@pytest.fixture(scope="module")
def run() -> dict[str, pl.DataFrame | int]:
    """The paper's sample, its test and classes, the reference and the matched accounts."""
    ref_dir = os.environ.get("PMSKILLS_REFERENCE_DIR")
    paths = DataPaths(Path(os.environ.get("PMSKILLS_DATA_DIR", DEFAULT_DATA_DIR)))
    if not ref_dir or not (Path(ref_dir) / CLASS_FILE).exists():
        pytest.skip("set PMSKILLS_REFERENCE_DIR to the folder of the paper's reference files")
    if not paths.interim_account_events_file.exists():
        pytest.skip(f"no interim tables in {paths.base_dir}")
    account_events, accounts, n_markets = paper_sample(paths)
    test = skill_test(account_events.lazy().filter(pl.col("pnl_nano").is_not_null()))
    classes = classify(test.lazy()).with_columns(pl.col("class").cast(pl.String)).collect()
    ref = reference(Path(ref_dir))
    both = (
        match(accounts, ref)
        .join(accounts.join(classes, on="account"), on="account")
        .join(ref, on="maker", suffix="_ref")
        .filter(pl.col("num_events_ref") >= MIN_EVENTS)
        .with_columns(
            same_data=pl.all_horizontal(pl.col(c) == pl.col(f"{c}_ref") for c in COUNTS)
            & ((pl.col("pnl") - pl.col("pnl_ref")).abs() < 0.01)
        )
    )
    return {
        "account_events": account_events,
        "n_markets": n_markets,
        "classes": classes,
        "ref": ref,
        "matched": both,
    }


def test_sample_matches_the_papers(run: dict) -> None:
    """Markets, events, accounts and account-events within 2% of the paper's (about 1% more)."""
    ae = run["account_events"]
    new = {
        "markets": run["n_markets"],
        "events": ae["event_id"].n_unique(),
        "accounts": ae["account"].n_unique(),
        "account-events": ae.height,
    }
    for what, n in new.items():
        assert abs(n / PAPER_SAMPLE[what] - 1) < 0.02, (what, n, PAPER_SAMPLE[what])
    assert ae["pnl_nano"].null_count() == 0  # every market of the sample has resolved


def test_class_counts_match_the_papers(run: dict) -> None:
    """Skilled and anti-skilled counts within 3% of the paper's, lucky and unlucky within 2%."""
    new = run["classes"]["class"].value_counts()
    old = run["ref"]["cls"].value_counts().rename({"cls": "class"})
    counts = {c: (n, m) for c, n, m in new.join(old, on="class", suffix="_ref").iter_rows()}
    tolerances = {"skilled": 0.03, "anti-skilled": 0.03, "lucky": 0.02, "unlucky": 0.02}
    for cls, tolerance in tolerances.items():
        n, m = counts[cls]
        assert abs(n / m - 1) < tolerance, (cls, n, m)


def test_accounts_are_matched(run: dict) -> None:
    """At least 90% of the paper's accounts with 10 events are matched, and 93% of those have the
    same counts and PnL."""
    both, ref = run["matched"], run["ref"]
    assert both.height / ref.filter(pl.col("num_events") >= MIN_EVENTS).height > 0.90
    assert both["same_data"].mean() > 0.93


def test_pvalues_agree_up_to_simulation_noise(run: dict) -> None:
    """On accounts with the same data, p-values correlate above 0.995 and differ by 0.015 on
    average, the size of the noise of two independent sets of N_DRAWS draws."""
    same = run["matched"].filter("same_data")
    assert same.select(pl.corr("p", "p_ref")).item() > 0.995
    assert (same["p"] - same["p_ref"]).abs().mean() < 0.015


def test_classes_agree_except_near_the_cutoffs(run: dict) -> None:
    """On accounts with the same data, 98% keep their class, and 90% of those that switch have a
    paper p-value within 2 standard errors of a cutoff, the standard error of the difference of
    two p-values from independent draws."""
    same = run["matched"].filter("same_data")
    switched = same.filter(pl.col("class") != pl.col("cls_ref"))
    se = (2 * pl.col("p_ref") * (1 - pl.col("p_ref")) / N_DRAWS).sqrt()
    near = ((pl.col("p_ref") - 0.05).abs() < 2 * se) | ((pl.col("p_ref") - 0.95).abs() < 2 * se)
    assert 1 - switched.height / same.height > 0.98
    assert switched.select(near.mean()).item() > 0.90
