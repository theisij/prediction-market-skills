"""The skill test by sign randomization on the account-event table: the draws are hashed in Polars,
the random PnLs summed and counted in a numba kernel.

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
  not depend on the order of addition, so the counts are deterministic, and a random PnL equal to
  the actual one in exact arithmetic is counted as a tie.

An event can have several rows, one per month in which some of its markets resolved (#32). Its rows
share the event's draws, so their signed sum is the signed event PnL, and the number of events
counts each event once.

The kernel keeps an account's 1,000 random PnLs as running sums, so one pass gives the test at the
end of every period (e.g. month of resolution), each on the account's events up to that period.
"""

from collections.abc import Sequence

import numba as nb
import numpy as np
import polars as pl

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
    """The sign of draw b (0-based), 1 (keep) or -1 (flip): bit b mod 64 of `bits_{b // 64}`. The
    definition `_counts` implements."""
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


@nb.njit(parallel=True, cache=True)
def _counts(
    bits: np.ndarray,
    pnl: np.ndarray,
    new_event: np.ndarray,
    account_starts: np.ndarray,
    test_starts: np.ndarray,
    n_draws: int,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Per test: the counts of draws whose random PnL is above (`gt`) and equal to (`eq`) the actual
    PnL, the actual PnL and the number of events, all on the account's events up to the test's end.

    Rows (events or parts of events, with their draw bits and PnL) are sorted by account and test;
    `new_event` is 1 on the first row of each of the account's events. The rows of test t
    are test_starts[t] to test_starts[t + 1] and the tests of account a are account_starts[a] to
    account_starts[a + 1]. Accounts run in parallel; each keeps its random PnLs as running sums.
    """
    n_tests = test_starts.size - 1
    gt = np.zeros(n_tests, np.uint32)
    eq = np.zeros(n_tests, np.uint32)
    actual = np.zeros(n_tests, np.int64)
    n_events = np.zeros(n_tests, np.uint32)
    for a in nb.prange(account_starts.size - 1):
        sims = np.zeros(n_draws, np.int64)
        total = 0
        seen = 0
        for t in range(account_starts[a], account_starts[a + 1]):
            for r in range(test_starts[t], test_starts[t + 1]):
                x = pnl[r]
                total += x
                seen += new_event[r]
                for w in range(bits.shape[1]):
                    word = bits[r, w]
                    for j in range(min(64, n_draws - 64 * w)):
                        keep = np.int64((word >> np.uint64(j)) & np.uint64(1))
                        sims[64 * w + j] += x * (2 * keep - 1)
            above = 0
            ties = 0
            for b in range(n_draws):
                above += sims[b] > total
                ties += sims[b] == total
            gt[t] = above
            eq[t] = ties
            actual[t] = total
            n_events[t] = seen
    return gt, eq, actual, n_events


def _starts(first: pl.Series) -> np.ndarray:
    """The row offsets of the blocks whose first rows `first` marks, closed by the row count."""
    return np.append(first.arg_true().to_numpy(), first.len()).astype(np.int64)


def _first(columns: list[str]) -> pl.Expr:
    """Whether a row is the first of its block of equal `columns` in a sorted frame."""
    return pl.any_horizontal(pl.col(c) != pl.col(c).shift(1) for c in columns).fill_null(True)


def skill_test(
    account_events: pl.LazyFrame,
    period: str | None = None,
    n_draws: int = N_DRAWS,
    seed: int = SEED,
) -> pl.DataFrame:
    """Per account: number of events, actual PnL, counts of draws whose random PnL is above (`gt`)
    and equal to (`eq`) the actual PnL, the number of draws and the p-value, `pvalue()`.

    `account_events` holds `account`, `event_id` and `pnl_nano`, one or more rows per account and
    event, and only the rows that enter the test (resolved, so `pnl_nano` is not null). An event's
    rows share its draws, and `n_events` counts distinct events. The output `pnl` is
    the exact sum in dollars. With `period`, a column of `account_events` such as the month of
    resolution, there is one row per account and period in which it has events, each the test on
    the account's events up to and including that period. Rows are sorted by account (and period).
    """
    keys = ["account"] if period is None else ["account", period]
    events = account_events.select(*keys, "event_id", "pnl_nano")
    events = (
        with_draw_bits(with_draw_key(events, seed), n_draws)
        .sort(keys)
        .with_columns(new_event=pl.col("event_id").is_first_distinct().over("account"))
        .collect()
    )
    first_row = events.select(_first(keys)).to_series()
    tests = events.select(keys).filter(first_row)
    gt, eq, pnl, n_events = _counts(
        np.ascontiguousarray(events.select(pl.col(r"^bits_\d+$")).to_numpy()),
        events["pnl_nano"].to_numpy(),
        events["new_event"].cast(pl.UInt8).to_numpy(),
        _starts(tests.select(_first(["account"])).to_series()),
        _starts(first_row),
        n_draws,
    )
    return tests.with_columns(
        n_events=n_events,
        pnl=pl.Series(pnl) / PNL_SCALE,
        gt=gt,
        eq=eq,
        n_draws=pl.lit(n_draws, pl.UInt32),
    ).with_columns(p=pvalue())
