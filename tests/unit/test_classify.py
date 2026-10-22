"""Tests for pmskills.classify, on hand-written skill-test rows."""

import polars as pl
import pytest

from pmskills.classify import classify
from pmskills.skill import skill_test

ALICE = "0x" + "a1" * 20
BOB = "0x" + "b0" * 20
N = 1000


def labels(rows: list[tuple[int, float, int, int]]) -> list[str]:
    """The classes of skill-test rows (n_events, pnl, gt, eq), with N draws."""
    n_events, pnl, gt, eq = zip(*rows, strict=True)
    test = pl.LazyFrame(
        {"n_events": n_events, "pnl": pnl, "gt": gt, "eq": eq},
        schema={"n_events": pl.UInt32, "pnl": pl.Float64, "gt": pl.UInt32, "eq": pl.UInt32},
    )
    return classify(test, N).collect()["class"].to_list()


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
def test_labels_skill_test_output() -> None:
    """On the skill test's own output: 20 events of +1 are skilled, the same 9 are lucky."""
    rows = [(ALICE, e, 1.0) for e in range(20)] + [(BOB, e, 1.0) for e in range(9)]
    events = pl.LazyFrame(
        dict(zip(("account", "event_id", "pnl"), zip(*rows, strict=True), strict=True))
    )
    out = classify(skill_test(events)).sort("account").collect()
    assert out["class"].to_list() == ["skilled", "lucky"]
