"""The four account classes from the skill test: skilled, anti-skilled, lucky and unlucky.

Reproduces legacy `skill_flags` (with `exact=True`) and `label_groups`
(legacy_code/skill_test/pmlib/classify.py), without the market-maker class: every account goes
through the test.
"""

from fractions import Fraction

import polars as pl

from pmskills.config import MIN_EVENTS, P_ANTI_SKILLED, P_SKILLED
from pmskills.skill import TWO_K, TWO_N

CLASSES: tuple[str, ...] = ("skilled", "lucky", "unlucky", "anti-skilled")


def p_below(two_k: pl.Expr, cutoff: Fraction, min_events: int) -> pl.Expr:
    """Whether an account has at least `min_events` events and a clipped p-value, with mid-p
    two_k / TWO_N, below `cutoff` = a / b, in integer arithmetic, so no rounding decides an
    account at the cutoff.

    The p-value min(max(mid-p, 2^-(E+1)), 1 − 2^-(E+1)) is below a cutoff of at most 1/2 when the
    mid-p is (b two_k < a TWO_N) and so is the clip floor 2^-(E+1), which holds from
    E = (b // a).bit_length() − 1 events on; the ceiling is at least 1/2 and never matters. A
    denominator of at most 10^6 keeps the products far inside Int64.
    """
    assert 0 < cutoff <= Fraction(1, 2), f"cutoff {cutoff} is not in (0, 1/2]"
    assert cutoff.denominator <= 10**6, f"cutoff {cutoff}: use a small fraction, e.g. 1/20"
    a, b = cutoff.numerator, cutoff.denominator
    floor_events = (b // a).bit_length() - 1
    return (b * two_k < a * TWO_N) & (pl.col("n_events") >= max(min_events, floor_events))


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
    mirrored count TWO_N − TWO_K. The PnL is an exact integer sum divided by PNL_SCALE, so its
    sign is exact.
    """
    label = (
        pl.when(p_below(TWO_K, p_skilled, min_events))
        .then(pl.lit("skilled"))
        .when(p_below(TWO_N - TWO_K, 1 - p_anti_skilled, min_events))
        .then(pl.lit("anti-skilled"))
        .when(pl.col("pnl") > 0)
        .then(pl.lit("lucky"))
        .otherwise(pl.lit("unlucky"))
    )
    return test.with_columns(label.cast(pl.Enum(CLASSES)).alias("class"))
