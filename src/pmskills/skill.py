"""The skill test by sign randomization: one lazy Polars query on the account-event table.

Reproduces legacy `flip_test` and `pvalues` (legacy_code/skill_test/pmlib/skill.py). Under the null
of no skill each event's PnL is equally likely to have either sign; each draw keeps or flips every
event's sign, and an account's random PnL is the sum of its signed event PnLs.

Two changes from legacy:
- Draws are a hash of (seed, account, event, draw), not positions in one random stream over the
  rows of the table, so adding rows never changes the draws of existing ones. Each account-event's
  key seeds a splitmix64 stream; draw b is bit b mod 64 of output b // 64 (1 keeps the sign). The
  hash is plain UInt64 arithmetic, which wraps on overflow, rather than `Expr.hash`, which may
  change between Polars versions.
- PnLs are the account-event table's Int64 `pnl_nano`, in 1 / PNL_SCALE dollars. Integer sums do
  not depend on the order Polars adds in, which varies with threads and engine, so the counts are
  deterministic, and a random PnL equal to the actual one in exact arithmetic is counted as a tie.
"""

from collections.abc import Sequence

import numpy as np
import polars as pl
import polars.selectors as cs

from pmskills.config import N_DRAWS, PNL_SCALE, SEED

GOLDEN: int = 0x9E3779B97F4A7C15  # splitmix64 increment
MASK: int = 2**64 - 1

# The mid-p (gt + eq / 2) / n_draws of the skill-test output as the ratio of two Int64s.
TWO_K: pl.Expr = 2 * pl.col("gt").cast(pl.Int64) + pl.col("eq").cast(pl.Int64)
TWO_N: pl.Expr = 2 * pl.col("n_draws").cast(pl.Int64)


def _u64(value: int) -> pl.Expr:
    """A UInt64 literal."""
    return pl.lit(value, pl.UInt64)


def _shr(z: pl.Expr, k: int) -> pl.Expr:
    """Right shift of a UInt64 expression by k bits."""
    return z // _u64(2**k)


def mix(z: pl.Expr) -> pl.Expr:
    """The splitmix64 finalizer of a UInt64 expression."""
    z = (z ^ _shr(z, 30)) * _u64(0xBF58476D1CE4E5B9)
    z = (z ^ _shr(z, 27)) * _u64(0x94D049BB133111EB)
    return z ^ _shr(z, 31)


def with_draw_key(account_events: pl.LazyFrame, seed: int = SEED) -> pl.LazyFrame:
    """`account_events` with `key`, the UInt64 key of an account-event's draws, mixed from the seed,
    the 40 hex digits of `account` (in pieces of 16, 16 and 8) and `event_id`.

    Each mix is a column of its own: as one nested expression, every mix would copy its input
    eight times and the expression tree would grow eightfold per mix.
    """
    hex_digits = pl.col("account").str.slice(2)
    pieces = [
        hex_digits.str.slice(start, length).str.to_integer(base=16, dtype=pl.UInt64)
        for start, length in ((0, 16), (16, 16), (32, 8))
    ]
    lf = account_events.with_columns(key=_u64(seed))
    for piece in [*pieces, pl.col("event_id").cast(pl.UInt64)]:
        lf = lf.with_columns(key=mix(pl.col("key") ^ piece))
    return lf


def with_draw_bits(account_events: pl.LazyFrame, n_draws: int = N_DRAWS) -> pl.LazyFrame:
    """`account_events` (with `key`) with `bits_0`, `bits_1`, ...: outputs 0, 1, ... of the
    splitmix64 stream seeded with `key`, 64 draws each."""
    return account_events.with_columns(
        mix(pl.col("key") + _u64((j + 1) * GOLDEN & MASK)).alias(f"bits_{j}")
        for j in range((n_draws + 63) // 64)
    )


def draw_sign(b: int) -> pl.Expr:
    """The sign of draw b (0-based), 1 (keep) or -1 (flip): bit b mod 64 of `bits_{b // 64}`."""
    keep = (pl.col(f"bits_{b // 64}") & _u64(1 << (b % 64))) != 0
    return pl.when(keep).then(1).otherwise(-1)


def _true_divide(series: Sequence[pl.Series]) -> pl.Series:
    """The quotients of two integer series, each correctly rounded (numpy's division)."""
    return pl.Series(np.true_divide(series[0].to_numpy(), series[1].to_numpy()))


def pvalue() -> pl.Expr:
    """The p-value of skill-test counts: the mid-p TWO_K / TWO_N clipped to
    [2^-(E+1), 1 − 2^-(E+1)], E the number of events (with E events there are at most 2^E
    distinct random PnLs).

    The mid-p is divided in numpy, which rounds each quotient correctly, so p is below a cutoff
    exactly when the exact p-value is. Polars 2.0 divides by a constant column, such as the
    literal `n_draws`, by multiplying with its rounded reciprocal: 1900 / 2000 gives
    0.9500000000000001.
    """
    lo = 0.5 ** (pl.col("n_events") + 1)
    mid_p = pl.map_batches([TWO_K, TWO_N], _true_divide, pl.Float64, is_elementwise=True)
    return mid_p.clip(lo, 1 - lo)


def draw_sums(
    account_events: pl.LazyFrame, by: list[str], n_draws: int = N_DRAWS, seed: int = SEED
) -> pl.LazyFrame:
    """Per group of the `by` columns, which include `account`: the number of events, the actual
    PnL `pnl_nano` and the random PnLs `sim_0`, `sim_1`, ..., all exact integer sums.

    `account_events` holds `account`, `event_id`, `pnl_nano` and the `by` columns, one row per
    account and event, and only the events that enter the test (resolved, so `pnl_nano` is not
    null). Sums over groups add up to the sums over their union, so the groups can be months and
    running totals the test of all months so far.
    """
    pnl = pl.col("pnl_nano")
    events = account_events.select(*dict.fromkeys([*by, "event_id", "pnl_nano"]))
    return (
        with_draw_bits(with_draw_key(events, seed), n_draws)
        .group_by(by)
        .agg(
            pl.len().alias("n_events"),
            pnl.sum(),
            *[(pnl * draw_sign(b)).sum().alias(f"sim_{b}") for b in range(n_draws)],
        )
    )


def pvalues(sums: pl.LazyFrame, n_draws: int = N_DRAWS) -> pl.LazyFrame:
    """`sums` (`draw_sums` output) with the random PnLs replaced by the counts of draws whose
    random PnL is above (`gt`) and equal to (`eq`) the actual PnL, the number of draws and the
    p-value, `pvalue()`; `pnl_nano` becomes `pnl`, the exact sum in dollars."""
    pnl = pl.col("pnl_nano")
    sims = pl.col(r"^sim_\d+$")
    return (
        sums.with_columns(
            pnl=pnl / PNL_SCALE,
            gt=pl.sum_horizontal(sims > pnl),
            eq=pl.sum_horizontal(sims == pnl),
            n_draws=pl.lit(n_draws, pl.UInt32),
        )
        .drop(cs.matches(r"^sim_\d+$"), "pnl_nano")
        .with_columns(p=pvalue())
    )


def skill_test(
    account_events: pl.LazyFrame, n_draws: int = N_DRAWS, seed: int = SEED
) -> pl.LazyFrame:
    """Per account: number of events, actual PnL, counts of draws whose random PnL is above (`gt`)
    and equal to (`eq`) the actual PnL, the number of draws and the p-value (`pvalues`).

    `account_events` holds `account`, `event_id` and `pnl_nano`, one row per account and event, and
    only the events that enter the test (resolved, so `pnl_nano` is not null).
    """
    return pvalues(draw_sums(account_events, ["account"], n_draws, seed), n_draws)
