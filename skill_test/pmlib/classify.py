"""Account classification (old sections 4.1-4.2 and 5.1-5.3).

Market makers are identified by behaviour; the other accounts by the skill
test p-value (Stage 3) and realized PnL:
  Market Maker > Skilled (p < 0.05) > Anti-skilled (p > 0.95) > Lucky (PnL > 0) > Unlucky.
Skilled / anti-skilled flags exist only for accounts with at least `min_events`
events in the FULL sample; others fall through to Lucky / Unlucky.

Cutoff rule (Yunhan, 2026-10-08): strict on both sides and evaluated on the exact
draw counts, so floating point cannot decide accounts that sit exactly on 0.05
or 0.95. `exact=False` reproduces the old code (float comparison of the polars
mid-p, which counted p = 0.95 as > 0.95).
"""
import numpy as np
import polars as pl

GROUPS = ["Market Maker", "Skilled", "Lucky", "Unlucky", "Anti-skilled"]

# (min markets, min maker-volume share, min share of markets traded on both sides)
MM_SPECS = {
    "base": (100, 0.7, 0.7),        # main text
    "markets500": (500, 0.7, 0.7),  # tab:mm_account_counts, col. 1-2
    "markets10": (10, 0.7, 0.7),    # col. 3-4
    "orders80": (100, 0.8, 0.8),    # col. 5-6
    "orders50": (100, 0.5, 0.5),    # col. 7-8
}
P_SKILLED, P_ANTI, MIN_EVENTS = 0.05, 0.95, 10


# ── Market makers (cells 128-132, 159-162) ───────────────────────────────────
def market_maker_stats(tr: pl.DataFrame) -> pl.DataFrame:
    """Per account: markets traded, share of volume as the resting (maker) side,
    share of markets in which it traded both directions of the first token (cell 130).

    `tr` needs maker, marketid_int, amount_usdc, flag_maker, flag_taker,
    maker_direction_firsttoken (Stage 1 trades).
    """
    vol = tr.group_by("maker").agg(
        pl.n_unique("marketid_int").alias("num_markets"),
        pl.sum("amount_usdc").alias("total_volume"),
        (pl.col("amount_usdc") * pl.col("flag_maker")).sum().alias("maker_volume"),
        (pl.col("amount_usdc") * pl.col("flag_taker")).sum().alias("taker_volume"),
    ).with_columns((pl.col("maker_volume") / pl.col("total_volume")).alias("maker_volume_pct"))
    both = (tr.group_by(["maker", "marketid_int"])
              .agg(pl.n_unique("maker_direction_firsttoken").alias("n_dir"), pl.sum("amount_usdc").alias("market_volume"))
              .with_columns((pl.col("n_dir") == 2).cast(pl.Int32).alias("flag_2side"))
              .group_by("maker")
              .agg((pl.col("flag_2side").sum() / pl.len()).alias("market_bothside_pct")))
    return vol.join(both, on="maker", how="inner").sort("maker")


def flag_market_makers(stats: pl.DataFrame, spec: str = "base") -> pl.DataFrame:
    """flag_maker = 1 if all three thresholds of the spec are met (cell 132)."""
    m, v, b = MM_SPECS[spec]
    return stats.select("maker", ((pl.col("num_markets") >= m) & (pl.col("maker_volume_pct") >= v)
                                  & (pl.col("market_bothside_pct") >= b)).cast(pl.Int32).alias("flag_maker"))


# ── Skill flags (cells 139, 167, 169) ────────────────────────────────────────
def _fdr_threshold(p: np.ndarray, q: float) -> float:
    """Benjamini-Hochberg: largest p_(k) with p_(k) <= k/m * q (0 if none)."""
    p = np.sort(p)
    below = p <= np.arange(1, p.size + 1) / p.size * q
    return float(p[np.nonzero(below)[0].max()]) if below.any() else 0.0


def skill_flags(pv: pl.DataFrame, e_full: pl.DataFrame, min_events: int = MIN_EVENTS,
                multiple_testing: str = "", exact: bool = True) -> pl.DataFrame:
    """flag_skilled / flag_antiskilled for accounts with >= min_events full-sample events.

    pv     : Stage 3 p-values of one sample (maker, num_events = events in that sample,
             gt, eq, n_sim, pvalue)
    e_full : maker, E_full (events in the full sample; the old code filters on these
             for all three samples)
    multiple_testing: "" or "BH" (Benjamini-Hochberg per tail, q = 0.05, family = the
             accounts passing the filter; accounts flagged if p < threshold, as in the old code)
    exact  : True = rule (a) on exact counts; False = old float comparison
    """
    d = pv.join(e_full, on="maker", how="inner").filter(pl.col("E_full") >= min_events)
    if multiple_testing == "BH":
        if exact:   # p-values by exact division (numpy), not polars' multiply-by-reciprocal
            two = 2 * d["gt"].to_numpy().astype(np.int64) + d["eq"].to_numpy().astype(np.int64)
            lo = 0.5 ** (d["num_events"].to_numpy().astype(np.float64) + 1)
            p = np.clip(two / (2.0 * d["n_sim"].to_numpy()), lo, 1 - lo)
            d = d.with_columns(pl.Series("pvalue", p))
        p = d["pvalue"].to_numpy()
        t_s, t_a = _fdr_threshold(p, P_SKILLED), _fdr_threshold(1 - p, 1 - P_ANTI)
        sk = pl.col("pvalue") < t_s
        an = (1 - pl.col("pvalue")) < t_a
    elif exact:
        # clipped mid-p = min(max(midp, lo), 1 - lo), lo = 2^-(E+1); midp = (2 gt + eq) / (2 N)
        # p < 1/20  <=>  10 (2 gt + eq) < N  and lo < 1/20 (E >= 4); p > 19/20 likewise
        two = 2 * pl.col("gt").cast(pl.Int64) + pl.col("eq").cast(pl.Int64)
        n = pl.col("n_sim").cast(pl.Int64)
        floor_ok = pl.col("num_events") >= 4          # 2^-(E+1) < 0.05
        sk = (10 * two < n) & floor_ok
        an = (10 * two > 19 * n) & floor_ok
    else:
        sk = pl.col("pvalue") < P_SKILLED
        an = pl.col("pvalue") > P_ANTI
    return d.select("maker", "pvalue", sk.cast(pl.Int32).alias("flag_skilled"),
                    an.cast(pl.Int32).alias("flag_antiskilled"))


# ── Groups (cells 143, 171) ──────────────────────────────────────────────────
def label_groups(accounts: pl.DataFrame, pnl: pl.DataFrame, mm: pl.DataFrame, flags: pl.DataFrame) -> pl.DataFrame:
    """Group of every account in `accounts` (maker) for one sample.

    pnl   : maker, total_pnl in that sample (missing if the account did not trade in it)
    mm    : maker, flag_maker for that sample
    flags : output of skill_flags for that sample
    An account absent from the sample has no PnL and falls into Unlucky, as in the
    old code (Yunhan, 2026-10-08: keep the paper's convention).
    """
    d = (accounts.select("maker")
         .join(pnl.select("maker", "total_pnl"), on="maker", how="left")
         .join(mm, on="maker", how="left")
         .join(flags.select("maker", "flag_skilled", "flag_antiskilled"), on="maker", how="left"))
    group = (pl.when(pl.col("flag_maker") == 1).then(pl.lit("Market Maker"))
             .when(pl.col("flag_skilled") == 1).then(pl.lit("Skilled"))
             .when(pl.col("flag_antiskilled") == 1).then(pl.lit("Anti-skilled"))
             .when(pl.col("total_pnl") > 0).then(pl.lit("Lucky"))
             .otherwise(pl.lit("Unlucky")))
    return d.with_columns(group.alias("group")).select("maker", "group")
