"""The four account classes from the skill test: skilled, anti-skilled, lucky and unlucky.

Reproduces legacy `skill_flags` (with `exact=True`) and `label_groups`
(legacy_code/skill_test/pmlib/classify.py), without the market-maker class: every account goes
through the test.
"""

from fractions import Fraction

import polars as pl

from pmskills.config import MIN_EVENTS, P_ANTI_SKILLED, P_SKILLED

CLASSES: tuple[str, ...] = ("skilled", "lucky", "unlucky", "anti-skilled")


def p_below(two_k: pl.Expr, cutoff: Fraction) -> pl.Expr:
    """Whether the clipped p-value with mid-p two_k / (2 n_draws) is below `cutoff` = a / b, a
    cutoff at most 1/2, in integer arithmetic, so no rounding decides an account at the cutoff.

    The p-value min(max(mid-p, 2^-(E+1)), 1 − 2^-(E+1)) is below a / b when the mid-p is
    (b two_k < 2 a n_draws) and so is the clip floor 2^-(E+1), which holds from
    E = (b // a).bit_length() − 1 events on; the ceiling is at least 1/2 and never matters.
    """
    a, b = cutoff.numerator, cutoff.denominator
    n_draws = pl.col("n_draws").cast(pl.Int64)
    min_events = (b // a).bit_length() - 1
    return (b * two_k < 2 * a * n_draws) & (pl.col("n_events") >= min_events)


def classify(
    test: pl.LazyFrame,
    min_events: int = MIN_EVENTS,
    p_skilled: Fraction = P_SKILLED,
    p_anti_skilled: Fraction = P_ANTI_SKILLED,
) -> pl.LazyFrame:
    """`test`, the output of `skill.skill_test`, with `class`: skilled if p < p_skilled,
    anti-skilled if p > p_anti_skilled, both only for accounts with at least `min_events` events;
    otherwise lucky if the PnL is above 0 and unlucky if not.

    p > p_anti_skilled is 1 − p < 1 − p_anti_skilled, and 1 − p is the clipped mid-p of the
    mirrored count 2 n_draws − (2 gt + eq). The PnL is an exact integer sum divided by PNL_SCALE,
    so its sign is exact.
    """
    two_k = 2 * pl.col("gt").cast(pl.Int64) + pl.col("eq").cast(pl.Int64)
    tested = pl.col("n_events") >= min_events
    label = (
        pl.when(tested & p_below(two_k, p_skilled))
        .then(pl.lit("skilled"))
        .when(tested & p_below(2 * pl.col("n_draws").cast(pl.Int64) - two_k, 1 - p_anti_skilled))
        .then(pl.lit("anti-skilled"))
        .when(pl.col("pnl") > 0)
        .then(pl.lit("lucky"))
        .otherwise(pl.lit("unlucky"))
    )
    return test.with_columns(label.cast(pl.Enum(CLASSES)).alias("class"))
