"""The four account classes from the skill test: skilled, anti-skilled, lucky and unlucky.

Reproduces legacy `skill_flags` (with `exact=True`) and `label_groups`
(legacy_code/skill_test/pmlib/classify.py), without the market-maker class: every account goes
through the test.
"""

from fractions import Fraction

import polars as pl

from pmskills.config import MIN_EVENTS, N_DRAWS, P_ANTI_SKILLED, P_SKILLED

CLASSES: tuple[str, ...] = ("skilled", "lucky", "unlucky", "anti-skilled")


def midp_minus(cutoff: float, n_draws: int) -> pl.Expr:
    """2 N b (mid-p − cutoff) as an Int64, for the cutoff written as the fraction a / b and the
    mid-p (2 gt + eq) / (2 N): an integer whose sign is that of mid-p − cutoff, so no rounding
    decides an account exactly at the cutoff."""
    c = Fraction(str(cutoff))
    two_gt_eq = 2 * pl.col("gt").cast(pl.Int64) + pl.col("eq").cast(pl.Int64)
    return c.denominator * two_gt_eq - 2 * n_draws * c.numerator


def classify(test: pl.LazyFrame, n_draws: int = N_DRAWS) -> pl.LazyFrame:
    """`test`, the output of `skill.skill_test`, with `class`: skilled if p < P_SKILLED,
    anti-skilled if p > P_ANTI_SKILLED, both only for accounts with at least MIN_EVENTS events;
    otherwise lucky if the PnL is above 0 and unlucky if not.

    The cutoffs are compared with the unclipped mid-p on the integer counts. The clip to
    [2^-(E+1), 1 − 2^-(E+1)] cannot move a p-value across either cutoff once E >= 4
    (2^-5 < 0.05), which the MIN_EVENTS rule implies. The PnL is an exact integer sum divided by
    PNL_SCALE, so its sign is exact.
    """
    tested = pl.col("n_events") >= MIN_EVENTS
    label = (
        pl.when(tested & (midp_minus(P_SKILLED, n_draws) < 0))
        .then(pl.lit("skilled"))
        .when(tested & (midp_minus(P_ANTI_SKILLED, n_draws) > 0))
        .then(pl.lit("anti-skilled"))
        .when(pl.col("pnl") > 0)
        .then(pl.lit("lucky"))
        .otherwise(pl.lit("unlucky"))
    )
    return test.with_columns(label.cast(pl.Enum(CLASSES)).alias("class"))
