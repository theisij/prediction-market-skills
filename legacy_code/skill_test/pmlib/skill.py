"""Skill test by sign randomization (old sections 3.1, 4.2 and 5.2).

Under the null of no skill, each unit's PnL (unit = account-event here; any
level with one PnL per unit works, e.g. account-topic-hour) is equally likely
to have either sign. Each draw keeps or flips the sign of every unit with
probability 1/2; an account's simulated PnL is the sum of its signed unit PnLs.
The p-value compares the account's actual PnL with N_SIM simulated PnLs.

Draws (decided by Yunhan, 2026-10-07):
- one bit per unit per draw, in the fixed row order of the unit table
  (bit 1 = keep the sign, 0 = flip); draw b is the b-th call of
  RandomState(seed).random_sample(n_units) < 0.5, i.e. the old code's
  np.random.seed(2026); np.where(np.random.rand(n) < 0.5, 1, -1), applied to a
  sorted unit table instead of the unordered output of unique()
- the draws are stored (packed bits), so any subset of units (another event
  split, a topic) can be tested later without new draws
- full sample, training set and test set use the same draws
- seed 0 since 2026-10-08 (Yunhan); the paper's draws used seed 2026 (PAPER_SEED,
  kept only to check the code against the stored 2026-10-07 table)
"""
import numpy as np
import polars as pl

SEED = 0
PAPER_SEED = 2026
N_SIM = 1000


# ── Draws ────────────────────────────────────────────────────────────────────
def make_flips(n_units: int, n_sim: int = N_SIM, seed: int = SEED) -> np.ndarray:
    """Packed draws: uint8 array (n_sim, ceil(n_units / 8)); bit 1 = keep sign, 0 = flip."""
    rs = np.random.RandomState(seed)
    out = np.empty((n_sim, (n_units + 7) // 8), dtype=np.uint8)
    for b in range(n_sim):
        out[b] = np.packbits(rs.random_sample(n_units) < 0.5)
    return out


def signs(flips: np.ndarray, b: int, n_units: int) -> np.ndarray:
    """Draw b as a float vector of +1 (keep) / -1 (flip)."""
    return np.unpackbits(flips[b], count=n_units).astype(np.float64) * 2.0 - 1.0


# ── Test ─────────────────────────────────────────────────────────────────────
def flip_test(unit_account: np.ndarray, unit_pnl: np.ndarray, samples: dict, flips: np.ndarray,
              additive: tuple = None, progress_every: int = 100) -> dict:
    """Counts of simulated PnL above / equal to actual PnL, per account and sample.

    unit_account : account id of each unit, in the order the draws refer to
    unit_pnl     : PnL of each unit (Float64)
    samples      : {name: boolean mask over units}, e.g. full / train / test
    flips        : packed draws from make_flips (rows = draws)
    additive     : optional (whole, [parts]) sample names; asserts for every draw
                   that the parts' simulated PnL add up to the whole's (e.g.
                   train + test = full)

    Actual PnL is summed exactly like the simulated PnL (same bincount, all signs
    +1), so a simulated PnL equal to the actual one is counted as a tie.
    Returns {name: DataFrame(account, n_units, actual_pnl, gt, eq, n_sim)} and
    "_max_additivity_gap": the largest |parts - whole| relative to gross PnL.
    """
    accounts, code = np.unique(unit_account, return_inverse=True)
    n_acc, n_units, n_sim = len(accounts), len(unit_pnl), flips.shape[0]
    masks = {k: np.asarray(m, dtype=np.float64) for k, m in samples.items()}
    n_in = {k: np.bincount(code, weights=m, minlength=n_acc) for k, m in masks.items()}
    actual = {k: np.bincount(code, weights=unit_pnl * m, minlength=n_acc) for k, m in masks.items()}
    gt = {k: np.zeros(n_acc, dtype=np.int32) for k in samples}
    eq = {k: np.zeros(n_acc, dtype=np.int32) for k in samples}
    max_add_gap = 0.0
    if additive is not None:
        # rounding gap between summing all units at once and summing the parts
        # separately scales with the account's GROSS PnL, not its net
        gross = np.bincount(code, weights=np.abs(unit_pnl), minlength=n_acc)
        add_tol = 1e-9 + 64 * np.finfo(np.float64).eps * gross

    for b in range(n_sim):
        w = signs(flips, b, n_units) * unit_pnl
        sim = {k: np.bincount(code, weights=w * m, minlength=n_acc) for k, m in masks.items()}
        for k in samples:
            gt[k] += sim[k] > actual[k]
            eq[k] += sim[k] == actual[k]
        if additive is not None:
            whole, parts = additive
            gap = np.abs(sum(sim[p] for p in parts) - sim[whole])
            assert (gap <= add_tol).all(), f"draw {b}: parts do not add up to {whole} (max gap {gap.max()})"
            max_add_gap = max(max_add_gap, float((gap / np.maximum(gross, 1.0)).max()))
        if progress_every and (b + 1) % progress_every == 0:
            print(f"  draw {b + 1}/{n_sim}", flush=True)

    out = {}
    for k in samples:
        keep = n_in[k] > 0
        out[k] = pl.DataFrame({
            "account": accounts[keep], "n_units": n_in[k][keep].astype(np.int64),
            "actual_pnl": actual[k][keep], "gt": gt[k][keep], "eq": eq[k][keep],
        }).with_columns(pl.lit(n_sim).alias("n_sim"))
    out["_max_additivity_gap"] = max_add_gap
    return out


def pvalues(counts: pl.DataFrame, clip: bool = True) -> pl.DataFrame:
    """Mid-p, weak p and clipped mid-p (old compute_midp, cells 138 and 165).

    midp   = (#sim > actual + 0.5 #sim == actual) / N
    weak_p = (#sim >= actual) / N
    pvalue = midp clipped to [2^-(E+1), 1 - 2^-(E+1)], E = units of the account
             in the sample: with E units there are at most 2^E distinct
             simulated PnLs, so no p-value below 2^-(E+1) is attainable.
    """
    df = counts.with_columns(
        ((pl.col("gt") + pl.col("eq")) / pl.col("n_sim")).alias("weak_p"),
        ((pl.col("gt") + 0.5 * pl.col("eq")) / pl.col("n_sim")).alias("midp"),
    )
    if clip:
        lo = 0.5 ** (pl.col("n_units") + 1)
        df = df.with_columns(pl.col("midp").clip(lo, 1 - lo).alias("pvalue"))
    else:
        df = df.with_columns(pl.col("midp").alias("pvalue"))
    return df


def counts_from_sim_file(path, actual: pl.DataFrame, n_sim: int = N_SIM, chunk: int = 100) -> pl.DataFrame:
    """gt / eq counts from an old file of simulated account PnL (maker + total_pnl_sim_0..N-1).

    `actual` has columns maker, actual, E. Reads the draws in column chunks to
    limit memory. Used only to check `pvalues` against the old p-values.
    """
    makers = pl.read_parquet(path, columns=["maker"])
    a = makers.join(actual, on="maker", how="left")          # keeps the file's row order
    keep = a["actual"].is_not_null().to_numpy()
    act = a["actual"].to_numpy()[keep]
    gt = np.zeros(keep.sum(), dtype=np.int32)
    eq = np.zeros(keep.sum(), dtype=np.int32)
    for s in range(0, n_sim, chunk):
        cols = [f"total_pnl_sim_{i}" for i in range(s, min(s + chunk, n_sim))]
        m = pl.read_parquet(path, columns=cols).to_numpy()[keep]
        gt += (m > act[:, None]).sum(axis=1).astype(np.int32)
        eq += (m == act[:, None]).sum(axis=1).astype(np.int32)
    return pl.DataFrame({"account": a["maker"].to_numpy()[keep], "n_units": a["E"].to_numpy()[keep].astype(np.int64),
                         "actual_pnl": act, "gt": gt, "eq": eq}).with_columns(pl.lit(n_sim).alias("n_sim"))
