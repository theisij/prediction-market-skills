"""Group tables and figures (old sections 4.2-4.3 and 5.4).

fig:pvalue_pdf (cell 141), tab:sensitivity (cells 139, 152), tab:group_summary
(cells 145-150), tab:pnl_distribution (cell 155), tab:pnl_concentration
(cells 147, 156), tab:mm_account_counts, tab:persistence_transition (cells 174-177).
"""
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import polars as pl
from matplotlib.patches import Patch

from .classify import GROUPS, P_SKILLED, P_ANTI

PCTS = [0.01, 0.05, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 0.95, 0.99]


# ── Profit concentration (cell 147) ──────────────────────────────────────────
def profit_concentration(ae: pl.DataFrame) -> pl.DataFrame:
    """Per account, over its events with positive PnL: top-1/3/5 profit shares, RPC, HHI,
    effective number of events. `ae`: maker, event_id, pnl_ae (summed event PnL; the
    Stage 1 zero rule already sets |PnL| < 1e-9 to 0, so such events are not profits)."""
    pos = ae.filter(pl.col("pnl_ae") > 0).select("maker", "event_id", "pnl_ae")
    pos = (pos.with_columns((pl.col("pnl_ae") / pl.col("pnl_ae").sum().over("maker")).alias("share"))
              .sort(["maker", "pnl_ae"], descending=[False, True])
              .with_columns(pl.col("share").cum_sum().over("maker").alias("cum_share"),
                            pl.int_range(1, pl.len() + 1).over("maker").alias("rank")))
    out = pos.group_by("maker").agg(
        pl.len().alias("num_events_profits"),
        *[pl.col("cum_share").filter(pl.col("rank") <= k).max().alias(f"top{k}_share_pnl") for k in (1, 3, 5)],
        (pl.col("share") * pl.col("rank")).sum().alias("rpc"),
        (pl.col("share") ** 2).sum().alias("hhi"),
    ).with_columns((1 / pl.col("hhi")).alias("effective_num_events"))
    return out.sort("maker")


# ── tab:group_summary (cells 145-150) ────────────────────────────────────────
def group_summary(cls: pl.DataFrame, stats: pl.DataFrame, conc: pl.DataFrame, total_volume: float,
                  order: list = None) -> pd.DataFrame:
    """Panel A totals and Panel B averages by group (full sample).

    cls: maker, group; stats: Stage 1 account stats (full); conc: profit_concentration;
    total_volume: sum of amount_usdc over all sample trades (maker-side rows);
    order: groups (rows) of the output, default GROUPS (robust_maker: the four groups without market makers).
    PnL shares: positive groups relative to the sum of positive group PnL, negative
    groups relative to the sum of negative group PnL (as in the old code).
    """
    # Float32 inputs (legacy run) are summed in Float64: polars' Float32 group sums depend on the
    # (non-deterministic) summation order, so the legacy check would change from run to run
    d = cls.join(stats, on="maker", how="left").with_columns(pl.col(pl.Float32).cast(pl.Float64))
    g = d.group_by("group").agg(
        pl.len().alias("num_accounts"), pl.sum("total_pnl").alias("total_pnl"), pl.mean("total_pnl").alias("avg_pnl"),
        pl.mean("num_markets").alias("avg_num_markets"), pl.mean("num_events").alias("avg_num_events"),
        pl.sum("total_amount_usdc").alias("total_volume"), pl.mean("total_amount_usdc").alias("avg_volume"))
    n_all = cls.height
    g = g.with_columns((pl.col("num_accounts") / n_all * 100).alias("pct_accounts"),
                       (pl.col("total_volume") / total_volume * 100).alias("pct_total_volume"))
    profit = g.filter(pl.col("total_pnl") > 0)["total_pnl"].sum()
    loss = g.filter(pl.col("total_pnl") < 0)["total_pnl"].sum()
    # losing groups get a negative share, as printed in the paper (the old code stored it positive)
    g = g.with_columns(pl.when(pl.col("total_pnl") > 0).then(pl.col("total_pnl") / profit * 100)
                         .otherwise(-pl.col("total_pnl") / loss * 100).alias("pct_total_pnl"))
    c = conc.join(cls, on="maker", how="inner").group_by("group").agg(
        *[pl.mean(f"top{k}_share_pnl").alias(f"avg_top{k}_share_pnl") for k in (1, 3, 5)],
        pl.mean("rpc").alias("avg_rpc"), pl.mean("hhi").alias("avg_hhi"),
        pl.mean("effective_num_events").alias("avg_effective_num_events"))
    out = g.join(c, on="group", how="left").to_pandas().set_index("group").loc[GROUPS if order is None else order]
    return out


# ── tab:pnl_distribution (cell 155) ──────────────────────────────────────────
def pnl_distribution(cls: pl.DataFrame, stats: pl.DataFrame) -> pd.DataFrame:
    """pandas describe of account total PnL by group (linear interpolation, as in the old code)."""
    d = cls.join(stats.select("maker", "total_pnl"), on="maker", how="left").to_pandas()
    return d.groupby("group")["total_pnl"].describe(percentiles=PCTS).T[GROUPS]


# ── tab:sensitivity, tab:mm_account_counts ──────────────────────────────────
def count_groups(cls: pl.DataFrame) -> dict:
    return dict(cls.group_by("group").len().iter_rows())


# ── tab:persistence_transition (cells 174-177) ──────────────────────────────
def persistence(cls_train: pl.DataFrame, cls_test: pl.DataFrame, stats_train: pl.DataFrame, stats_test: pl.DataFrame,
                pv_train: pl.DataFrame, pv_test: pl.DataFrame, accounts: pl.DataFrame) -> tuple:
    """Panel A correlations and Panel B transition matrix.

    Panel A: correlation of normalized PnL ranks (ordinal ranks / max rank) and of
    p-values between training and test sets, over accounts with values in both; the
    restricted samples condition on the training value. Panel B: share of each
    training-set group in each test-set group, over all accounts (accounts absent from
    a half are Unlucky there, as in the paper).
    """
    d = (accounts.select("maker")
         .join(stats_train.select("maker", pl.col("total_pnl").alias("pnl_train")), on="maker", how="left")
         .join(stats_test.select("maker", pl.col("total_pnl").alias("pnl_test")), on="maker", how="left")
         .join(pv_train.select("maker", pl.col("pvalue").alias("p_train")), on="maker", how="left")
         .join(pv_test.select("maker", pl.col("pvalue").alias("p_test")), on="maker", how="left")
         .with_columns(pl.col("pnl_train").rank("ordinal").alias("r_train"), pl.col("pnl_test").rank("ordinal").alias("r_test"))
         .with_columns((pl.col("r_train") / pl.col("r_train").max()).alias("rs_train"),
                       (pl.col("r_test") / pl.col("r_test").max()).alias("rs_test"))).to_pandas()

    def corr(df, a, b):
        x = df[[a, b]].replace([np.inf, -np.inf], np.nan).dropna()
        return x[a].corr(x[b]), len(x)

    specs = [("pnl_rank_all", d, "rs_test", "rs_train"),
             ("pnl_rank_profit", d[d["pnl_train"] > 0], "rs_test", "rs_train"),
             ("pnl_rank_loss", d[d["pnl_train"] < 0], "rs_test", "rs_train"),
             ("pvalue_all", d, "p_test", "p_train"),
             ("pvalue_skill", d[d["p_train"] < 0.5], "p_test", "p_train"),
             ("pvalue_antiskill", d[d["p_train"] > 0.5], "p_test", "p_train")]
    panel_a = pd.DataFrame([{"spec": s, "corr": corr(df, a, b)[0], "nobs": corr(df, a, b)[1]} for s, df, a, b in specs]).set_index("spec")
    t = (cls_train.rename({"group": "group_train"}).join(cls_test.rename({"group": "group_test"}), on="maker", how="inner").to_pandas())
    panel_b = pd.crosstab(t["group_train"], t["group_test"], normalize="index").reindex(index=GROUPS, columns=GROUPS)
    return panel_a, panel_b


# ── fig:pvalue_pdf (cell 141) ────────────────────────────────────────────────
def plot_pvalue_hist(pvalues: np.ndarray, path=None):
    """Histogram of p-values (100 bins), skilled / anti-skilled tails coloured, right axis in %."""
    base = 20
    n_total = len(pvalues)
    fig, ax = plt.subplots(figsize=(16, 7))
    counts, edges = np.histogram(pvalues, bins=100, range=(0, 1))
    width = edges[1] - edges[0]
    centers = (edges[:-1] + edges[1:]) / 2
    colors = ["darkblue" if hi < P_SKILLED else "red" if lo > P_ANTI else "darkgray" for lo, hi in zip(edges[:-1], edges[1:])]
    ax.bar(centers, counts / 1000, width=width, color=colors, edgecolor="none")
    sk = [i for i, c in enumerate(colors) if c == "darkblue"]
    lo_ = [i for i, c in enumerate(colors) if c == "red"]
    ax.annotate("Skilled", xy=(centers[sk[-1]], counts[sk[-1]] / 1000), xytext=(0.04, counts[sk[-1]] / 1000 * 5),
                fontsize=base, color="darkblue")
    ax.annotate("Anti-skilled", xy=(centers[lo_[0]] - 0.01, counts[lo_[0]] / 1000 * 0.95), xytext=(0.85, counts[lo_[0]] / 1000 * 3),
                fontsize=base, color="red")
    mid = counts[np.argmin(np.abs(centers - 0.5))] / 1000
    ax.annotate("Others", xy=(0.5, mid * 1.05), xytext=(0.5, mid * 1.5), fontsize=base, color="dimgray", ha="center")
    ax.set_xlim(-0.02, 1.02)
    ax.set_xlabel("P-Value", fontsize=base)
    ax.set_ylabel("Number of Accounts (thousands)", fontsize=base)
    ax.tick_params(axis="both", labelsize=base)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax2 = ax.twinx()
    ylo, yhi = ax.get_ylim()
    ax2.set_ylim(ylo * 1000 / n_total * 100, yhi * 1000 / n_total * 100)
    ax2.set_ylabel("% of Accounts", fontsize=base)
    ax2.tick_params(axis="y", labelsize=base)
    ax2.spines["top"].set_visible(False)
    ax2.axhline(y=1, color="gray", linestyle="--", linewidth=3)
    ax.legend(handles=[Patch(facecolor="darkblue", label="Skilled (p < 0.05)"),
                       Patch(facecolor="red", label="Anti-skilled (p > 0.95)"),
                       Patch(facecolor="darkgray", label="Others")], fontsize=base, frameon=False)
    plt.tight_layout()
    if path is not None:
        plt.savefig(path, dpi=300)
    return fig


# ── LaTeX (layouts of the tables in main.tex) ────────────────────────────────
def _n(x, d=2, dollar_minus=True):
    s = f"{abs(x):,.{d}f}".replace(",", "{,}")
    return (("$-$" if dollar_minus else "-") + s) if (x < 0 and round(abs(x), d) > 0) else s


LAB = {"Market Maker": "Market Maker", "Skilled": "Skilled", "Lucky": "Lucky", "Unlucky": "Unlucky", "Anti-skilled": "Anti-skilled"}


def group_summary_tex(gs: pd.DataFrame) -> str:
    a = [f"    {LAB[g]} & {_n(r.num_accounts / 1e3)} & {_n(r.pct_accounts)} & {_n(r.total_pnl / 1e6)} & {_n(r.pct_total_pnl)} & "
         f"{_n(r.total_volume / 1e9)} & {_n(r.pct_total_volume)} \\\\" for g, r in gs.iterrows()]
    b = [f"    {LAB[g]} & {_n(r.avg_num_events)} & {_n(r.avg_num_markets)} & {_n(r.avg_pnl)} & {_n(r.avg_volume)} & "
         f"{_n(r.avg_top1_share_pnl * 100)} & {_n(r.avg_hhi)} \\\\" for g, r in gs.iterrows()]
    return rf"""\begin{{tabular}}{{lcccccc}}
    \toprule
    \multicolumn{{7}}{{l}}{{Panel A: Group-level Totals}} \\[0.3em]
     & \multicolumn{{2}}{{c}}{{Account}} & \multicolumn{{2}}{{c}}{{PnL}} & \multicolumn{{2}}{{c}}{{Volume}} \\
     \cmidrule(lr){{2-3}}\cmidrule(lr){{4-5}}\cmidrule(lr){{6-7}}
     & Number & Share & Amount & Share & Amount & Share \\
     & (Thousand) & (\%) & (Million \$) & (\%) & (Billion \$) & (\%) \\
     & (1) & (2) & (3) & (4) & (5) & (6) \\
    \midrule
{chr(10).join(a)}
    \midrule
    \multicolumn{{7}}{{l}}{{Panel B: Account-level Averages Within Group}} \\[0.3em]
     & Number of & Number of & PnL & Volume & Top 1 Event & Profit \\
     & Events & Markets & (\$) & (\$) & Profit Share (\%) & HHI \\
     & (1) & (2) & (3) & (4) & (5) & (6) \\
    \midrule
{chr(10).join(b)}
    \bottomrule
    \end{{tabular}}
"""


def sensitivity_tex(rows_a: list, rows_b: list) -> str:
    """rows: (label, skilled_n, skilled_pct_filtered, skilled_pct_all, anti_n, anti_pct_filtered, anti_pct_all)."""
    def line(r):
        return f"  {r[0]} & ${_n(r[1], 0)}$ & ${_n(r[2])}$ & ${_n(r[3])}$ & ${_n(r[4], 0)}$ & ${_n(r[5])}$ & ${_n(r[6])}$ \\\\"
    return rf"""\begin{{tabular}}{{lrrr@{{\hspace{{2em}}}}rrr}}
  \toprule
   & \multicolumn{{3}}{{c}}{{Skilled}} & \multicolumn{{3}}{{c}}{{Anti-skilled}} \\
  \cmidrule(lr){{2-4}}\cmidrule(lr){{5-7}}
   &  & \multicolumn{{2}}{{c}}{{As percentage of}} &  & \multicolumn{{2}}{{c}}{{As percentage of}} \\
  \cmidrule(lr){{3-4}}\cmidrule(lr){{6-7}}
  Event filter & Number & Filtered & All & Number & Filtered & All \\
  \midrule
  \multicolumn{{7}}{{l}}{{{{Panel A: No Multiple-testing Adjustment}}}} \\
  \addlinespace
{chr(10).join(line(r) for r in rows_a)}
  \addlinespace
  \multicolumn{{7}}{{l}}{{{{Panel B: Benjamini--Hochberg Adjustment}}}} \\
  \addlinespace
{chr(10).join(line(r) for r in rows_b)}
  \bottomrule
  \end{{tabular}}
"""


def pnl_distribution_tex(dist: pd.DataFrame) -> str:
    rows = [("count", "Obs", 0), ("mean", "Mean", 2), ("std", "Std", 2), ("min", "Min", 2)] + \
           [(f"{int(p * 100)}%", "Median" if p == 0.5 else f"{int(p * 100)}\\%", 2) for p in PCTS] + [("max", "Max", 2)]
    body = "\n".join(f"    {lab} & " + " & ".join(_n(dist.loc[k, g], d) for g in GROUPS) + r" \\" for k, lab, d in rows)
    return rf"""\begin{{tabular}}{{lccccc}}
    \toprule
     & Market Maker & Skilled & Lucky & Unlucky & Anti-skilled \\
    \midrule
{body}
    \bottomrule
    \end{{tabular}}
"""


def pnl_concentration_tex(gs: pd.DataFrame) -> str:
    body = "\n".join(f"    {LAB[g]} & {_n(r.avg_top1_share_pnl)} & {_n(r.avg_top3_share_pnl)} & {_n(r.avg_top5_share_pnl)} & "
                     f"{_n(r.avg_rpc)} & {_n(r.avg_hhi)} & {_n(r.avg_effective_num_events)} \\\\" for g, r in gs.iterrows())
    return rf"""\begin{{tabular}}{{lcccccc}}
    \toprule
     & Top 1 & Top 3 & Top 5 & & & Eff. Num. \\
     & Share & Share & Share & RPC & HHI & Events \\
     & (1) & (2) & (3) & (4) & (5) & (6) \\
    \midrule
{body}
    \bottomrule
    \end{{tabular}}
"""


def mm_account_counts_tex(cells: dict) -> str:
    """cells: {spec: (mm_k, mm_pct, skilled_k, skilled_pct)} for markets500, markets10, orders80, orders50."""
    order = ["markets500", "markets10", "orders80", "orders50"]
    mm = " & ".join(f"{_n(cells[s][0])} & {_n(cells[s][1])}" for s in order)
    sk = " & ".join(f"{_n(cells[s][2])} & {_n(cells[s][3])}" for s in order)
    return rf"""\begin{{tabular}}{{lcccccccc}}
    \toprule
     & \multicolumn{{4}}{{c}}{{Market-count threshold}} & \multicolumn{{4}}{{c}}{{Order thresholds}} \\
     \cmidrule(lr){{2-5}}\cmidrule(lr){{6-9}}
     & \multicolumn{{2}}{{c}}{{$\geq$500}} & \multicolumn{{2}}{{c}}{{$\geq$10}} & \multicolumn{{2}}{{c}}{{$\geq$80\%}} & \multicolumn{{2}}{{c}}{{$\geq$50\%}} \\
     \cmidrule(lr){{2-3}}\cmidrule(lr){{4-5}}\cmidrule(lr){{6-7}}\cmidrule(lr){{8-9}}
     & Accounts & Share & Accounts & Share & Accounts & Share & Accounts & Share \\
     & (000s) & (\%) & (000s) & (\%) & (000s) & (\%) & (000s) & (\%) \\
     & (1) & (2) & (3) & (4) & (5) & (6) & (7) & (8) \\
    \midrule
    Market Maker & {mm} \\
    Skilled      & {sk} \\
    \bottomrule
    \end{{tabular}}
"""


def persistence_tex(panel_a: pd.DataFrame, panel_b: pd.DataFrame) -> str:
    cols = ["pnl_rank_all", "pnl_rank_profit", "pnl_rank_loss", "pvalue_all", "pvalue_skill", "pvalue_antiskill"]
    corr = " & ".join(_n(panel_a.loc[c, "corr"], 2, dollar_minus=False) for c in cols)
    obs = " & ".join(_n(panel_a.loc[c, "nobs"], 0) for c in cols)
    rows = []
    for i, g in enumerate(GROUPS):
        end = r" \\[0.4em]" if i < len(GROUPS) - 1 else r" \\"
        rows.append(f"    \\multicolumn{{2}}{{l}}{{{g}}} & " + " & ".join(_n(panel_b.loc[g, c]) for c in GROUPS) + end)
    return rf"""\begin{{tabular}}{{lcccccc}}
    \toprule
    \multicolumn{{7}}{{l}}{{Panel A: Correlation of Profit and Skill Measures between the Training Set and the Test Set}} \\[0.4em]
    & \multicolumn{{3}}{{c}}{{Variable: PnL Rank}} & \multicolumn{{3}}{{c}}{{Variable: $p$-value}} \\
    \cmidrule(lr){{2-4}}\cmidrule(lr){{5-7}}
    & Full & \multicolumn{{2}}{{c}}{{Restricted Sample}} & Full & \multicolumn{{2}}{{c}}{{Restricted Sample}} \\
    \cmidrule(lr){{3-4}}\cmidrule(lr){{6-7}}
    & Sample & Profit & Loss & Sample & Skill & Non-skill \\[0.2em]
    & & $\text{{PnL}}^{{\text{{train}}}}>0$ & $\text{{PnL}}^{{\text{{train}}}}<0$ & & $p^{{\text{{train}}}}<0.5$ & $p^{{\text{{train}}}}>0.5$ \\
    & (1) & (2) & (3) & (4) & (5) & (6) \\
    \midrule
    Correlation & {corr} \\[0.4em]
    Observations & {obs} \\[0.2em]
    \midrule
    \multicolumn{{7}}{{l}}{{Panel B: Transition Matrix from the Training Set to the Test Set}} \\[0.4em]
    & & \multicolumn{{5}}{{c}}{{Test Set}} \\
    \cmidrule(lr){{3-7}}
    \multicolumn{{2}}{{l}}{{}} & Market &  &  &  &  \\
    \multicolumn{{2}}{{l}}{{Training Set}} & Maker & Skilled & Lucky & Unlucky & Anti-skilled \\
    \midrule
{chr(10).join(rows)}
    \bottomrule
    \end{{tabular}}
"""
