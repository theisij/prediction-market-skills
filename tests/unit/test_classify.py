"""Tests for pmskills.classify, on hand-written skill-test rows."""

import random
from fractions import Fraction

import polars as pl
import pytest

from pmskills.classify import classify, p_below
from pmskills.skill import skill_test
from tests.unit.test_skill import ALICE, BOB, table

N = 1000


def labels(rows: list[tuple[int, float, int, int]], **kwargs: int | Fraction) -> list[str]:
    """The classes of skill-test rows (n_events, pnl, gt, eq), with N draws."""
    n_events, pnl, gt, eq = zip(*rows, strict=True)
    test = pl.LazyFrame(
        {"n_events": n_events, "pnl": pnl, "gt": gt, "eq": eq, "n_draws": [N] * len(rows)},
        schema={
            "n_events": pl.UInt32,
            "pnl": pl.Float64,
            "gt": pl.UInt32,
            "eq": pl.UInt32,
            "n_draws": pl.UInt32,
        },
    )
    return classify(test, **kwargs).collect()["class"].to_list()  # type: ignore[arg-type]


@pytest.mark.unit
@pytest.mark.parametrize(
    ("cutoff", "rows", "expected"),
    [
        # mid-p 99/2000 is below 1/20, 100/2000 is at it, 101/2000 above
        (Fraction(1, 20), [(10, 99), (10, 100), (10, 101)], [True, False, False]),
        # mid-p 0: the floor 2^-4 = 0.0625 keeps E = 3 above 1/20, 2^-5 lets E = 4 below
        (Fraction(1, 20), [(3, 0), (4, 0)], [False, True]),
        # at 1/16 the floor 2^-4 equals the cutoff at E = 3, which is not below
        (Fraction(1, 16), [(3, 0), (4, 0), (10, 124), (10, 125)], [False, True, True, False]),
    ],
)
def test_p_below(cutoff: Fraction, rows: list[tuple[int, int]], expected: list[bool]) -> None:
    """The clipped p-value is below the cutoff only when both the mid-p and the clip floor are."""
    n_events, two_k = zip(*rows, strict=True)
    frame = pl.DataFrame({"n_events": n_events, "two_k": two_k, "n_draws": [N] * len(rows)})
    assert frame.select(p_below(pl.col("two_k"), cutoff)).to_series().to_list() == expected


@pytest.mark.unit
def test_each_class() -> None:
    """Low p is skilled and high p anti-skilled whatever the PnL; between, the sign of the PnL
    decides, and a PnL of exactly 0 is unlucky."""
    rows = [(20, -5.0, 0, 10), (20, 5.0, 990, 10), (20, 5.0, 400, 0), (20, -5.0, 400, 0)]
    assert labels(rows) == ["skilled", "anti-skilled", "lucky", "unlucky"]
    assert labels([(20, 0.0, 400, 0)]) == ["unlucky"]


@pytest.mark.unit
@pytest.mark.parametrize(
    ("gt", "eq", "expected"),
    [
        (50, 0, "lucky"),  # p = 0.05 exactly: not below the cutoff
        (49, 2, "lucky"),  # p = 0.05 with ties counted half
        (49, 1, "skilled"),  # p = 0.0495
        (950, 0, "lucky"),  # p = 0.95 exactly: not above the cutoff
        (949, 3, "anti-skilled"),  # p = 0.9505
    ],
)
def test_cutoffs_are_strict(gt: int, eq: int, expected: str) -> None:
    """Accounts exactly at p = 0.05 or 0.95 are neither skilled nor anti-skilled."""
    assert labels([(20, 1.0, gt, eq)]) == [expected]


@pytest.mark.unit
def test_ten_event_rule() -> None:
    """With 9 events the PnL decides even at p = 0 or 1; with 10 the test does."""
    rows = [(9, 1.0, 0, 0), (9, 1.0, N, 0), (10, 1.0, 0, 0), (10, 1.0, N, 0)]
    assert labels(rows) == ["lucky", "lucky", "skilled", "anti-skilled"]


@pytest.mark.unit
def test_any_min_events() -> None:
    """Without an event minimum the clip still decides: with 3 events p is at least 2^-4 and at
    most 1 − 2^-4, so neither tail; with 4 both; with 0 events p is 1/2."""
    rows = [(0, 1.0, 0, 0), (3, 1.0, 0, 0), (3, 1.0, N, 0), (4, 1.0, 0, 0), (4, 1.0, N, 0)]
    assert labels(rows, min_events=0) == ["lucky", "lucky", "lucky", "skilled", "anti-skilled"]


@pytest.mark.unit
def test_custom_cutoffs() -> None:
    """p = 0.06 and 0.94 are in neither tail at the default cutoffs, in both at 1/10 and 9/10."""
    rows = [(20, 1.0, 60, 0), (20, 1.0, 940, 0)]
    assert labels(rows) == ["lucky", "lucky"]
    wide = {"p_skilled": Fraction(1, 10), "p_anti_skilled": Fraction(9, 10)}
    assert labels(rows, **wide) == ["skilled", "anti-skilled"]


@pytest.mark.unit
def test_labels_skill_test_output() -> None:
    """On the skill test's own output: 20 events of +1 are skilled, the same 9 are lucky."""
    rows = [(ALICE, e, 1.0) for e in range(20)] + [(BOB, e, 1.0) for e in range(9)]
    out = classify(skill_test(table(rows))).sort("account").collect()
    assert out["class"].to_list() == ["skilled", "lucky"]


@pytest.mark.unit
def test_agrees_with_published_pvalue() -> None:
    """On the skill test's output for 300 random accounts with 1 to 12 events and 40 draws, the
    tails are exactly the accounts whose `p` column is below 0.05 or above 0.95."""
    rng = random.Random(0)
    rows = []
    for i in range(300):
        drift = rng.uniform(-2, 2)
        rows += [
            (f"0x{i:040x}", e, round(rng.gauss(drift, 1), 1)) for e in range(rng.randint(1, 12))
        ]
    out = classify(skill_test(table(rows), n_draws=40), min_events=0).collect()
    out = out.filter((pl.col("p") - 0.05).abs() > 1e-9, (pl.col("p") - 0.95).abs() > 1e-9)
    assert (out["class"] == "skilled").to_list() == (out["p"] < 0.05).to_list()
    assert (out["class"] == "anti-skilled").to_list() == (out["p"] > 0.95).to_list()
    assert {"skilled", "anti-skilled", "lucky", "unlucky"} <= set(out["class"])
