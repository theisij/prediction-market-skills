"""Tests for pmskills.skill, on hand-written account-event tables."""

import polars as pl
import pytest

from pmskills.skill import (
    GOLDEN,
    MASK,
    _true_divide,
    _u64,
    mix,
    pvalue,
    skill_test,
    with_draw_bits,
    with_draw_key,
)
from tests.unit.accounts import ALICE, BOB, N, table


def result(rows: list[tuple[str, int, float]]) -> dict[str, dict]:
    """The skill test of `rows`, by account."""
    out = skill_test(table(rows))
    return {r["account"]: r for r in out.iter_rows(named=True)}


def draw_sign(b: int) -> pl.Expr:
    """The sign of draw b (0-based), 1 (keep) or -1 (flip): bit b mod 64 of `bits_{b // 64}`. The
    definition `skill._counts` implements."""
    keep = (pl.col(f"bits_{b // 64}") & _u64(1 << (b % 64))) != 0
    return pl.when(keep).then(1).otherwise(-1)


def signs(rows: list[tuple[str, int, float]], n: int = N) -> pl.DataFrame:
    """The signs of draws 0, ..., n − 1 of each row, one column per draw."""
    return (
        with_draw_bits(with_draw_key(table(rows)), n)
        .select(draw_sign(b).alias(str(b)) for b in range(n))
        .collect()
    )


def splitmix(z: int) -> int:
    """The splitmix64 finalizer in Python integers, the reference for the Polars expression."""
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK
    return z ^ (z >> 31)


@pytest.mark.unit
def test_draws_match_reference_hash() -> None:
    """The Polars UInt64 arithmetic (wrapping products, shifts as divisions) gives the splitmix64
    hash of a Python reference, for the key and the signs of two blocks of 64 draws."""
    account, event = "0x" + "f0e1d2c3b4a59687" * 2 + "0123abcd", 903799
    key = 0
    for piece in ("f0e1d2c3b4a59687", "f0e1d2c3b4a59687", "0123abcd"):
        key = splitmix(key ^ int(piece, 16))
    key = splitmix(key ^ event)
    bits = [splitmix((key + (j + 1) * GOLDEN) & MASK) for j in range(2)]
    expected = [1 if bits[b // 64] >> (b % 64) & 1 else -1 for b in range(128)]

    row = [(account, event, 1.0)]
    assert with_draw_key(table(row)).collect()["key"][0] == key
    assert list(signs(row, 128).row(0)) == expected


@pytest.mark.unit
def test_draws_match_published_values() -> None:
    """Known answers, so a wrong constant cannot hide in both the code and the Python reference:
    the first three outputs of splitmix64 from seed 0 (Vigna's reference implementation,
    https://prng.di.unimi.it/splitmix64.c), and the draw key of one account and event, which every
    published classification depends on."""
    first = pl.select(mix(_u64(j * GOLDEN & MASK)).alias(str(j)) for j in (1, 2, 3)).row(0)
    assert first == (0xE220A8397B1DCDAF, 0x6E789E6AA1B965F4, 0x06C45D188009454F)
    row = [("0x" + "f0e1d2c3b4a59687" * 2 + "0123abcd", 903799, 1.0)]
    assert with_draw_key(table(row)).collect()["key"][0] == 0x76008E97063D4FBC


@pytest.mark.unit
def test_draws_differ_across_events_and_accounts() -> None:
    """Draws are about half keeps, and differ between events and between accounts."""
    s = signs([(ALICE, 1, 0.0), (ALICE, 2, 0.0), (BOB, 1, 0.0)]).transpose()
    assert s.select((pl.all() > 0).mean()).row(0) == pytest.approx((0.5,) * 3, abs=0.05)
    assert (s[:, 0] != s[:, 1]).any() and (s[:, 0] != s[:, 2]).any()


@pytest.mark.unit
def test_draws_do_not_depend_on_other_rows() -> None:
    """Rows of another account in the same and new events, added before Alice's rows and with
    hers reversed, leave her counts unchanged."""
    alice = [(ALICE, e, float(e % 7 - 3)) for e in range(1, 30)]
    more = [(BOB, e, 2.0) for e in range(1, 50)]
    assert result(alice)[ALICE] == result(more + alice[::-1])[ALICE]


@pytest.mark.unit
def test_actual_pnl_and_events() -> None:
    """The actual PnL is the sum of the account's event PnLs, E its number of events."""
    alice = result([(ALICE, 1, 3.0), (ALICE, 2, -1.0), (BOB, 1, 2.0)])[ALICE]
    assert (alice["n_events"], alice["pnl"]) == (2, 2.0)


@pytest.mark.unit
def test_exact_ties() -> None:
    """0.1 + 0.2 − 0.3 is 5.6e-17 in floating point, but 0 in exact arithmetic: a draw that keeps
    5 and gives the other three events one common sign ties with the actual PnL."""
    rows = [(ALICE, 1, 0.1), (ALICE, 2, 0.2), (ALICE, 3, -0.3), (ALICE, 4, 5.0)]
    s = signs(rows).transpose()
    ties = ((s[:, 0] == s[:, 1]) & (s[:, 1] == s[:, 2]) & (s[:, 3] == 1)).sum()
    assert ties > 0 and result(rows)[ALICE]["eq"] == ties


@pytest.mark.unit
def test_same_result_in_any_row_order() -> None:
    """The rows in either order give the same counts and PnL."""
    rows = [(a, e, (-1) ** e * 0.1 * e) for a in (ALICE, BOB) for e in range(40)]
    assert result(rows) == result(rows[::-1])


@pytest.mark.unit
def test_periods_are_running_tests() -> None:
    """With a period column, each account's row of a period is the test on its events up to and
    including that period; periods without events of the account have no row."""
    accounts = enumerate((ALICE, BOB))
    rows = [(a, e, float((5 * e + i) % 9 - 4)) for i, a in accounts for e in range(30)]
    period = [e % 3 if a == ALICE else 2 * (e % 2) for a, e, _ in rows]
    events = table(rows).with_columns(period=pl.Series(period))
    out = skill_test(events, period="period")
    tests = out.select("account", "period").rows()
    assert tests == [(ALICE, 0), (ALICE, 1), (ALICE, 2), (BOB, 0), (BOB, 2)]
    for account, last in tests:
        scratch = skill_test(events.filter(pl.col("period") <= last)).filter(account=account)
        assert out.filter(account=account, period=last).drop("period").equals(scratch)


@pytest.mark.unit
def test_event_split_over_rows_is_one_event() -> None:
    """An event whose PnL is split over two rows, in one period or two, gives the test of one row
    with the sum: its rows share the event's draws and count as one event."""
    whole = [
        (a, e, float((3 * e + i) % 7 - 3)) for i, a in enumerate((ALICE, BOB)) for e in range(25)
    ]
    early = [(a, e, x / 4) for a, e, x in whole if e % 2]
    late = [(a, e, x - x / 4 if e % 2 else x) for a, e, x in whole]
    assert result(early + late) == result(whole)
    periods = pl.concat(
        [table(early).with_columns(period=pl.lit(0)), table(late).with_columns(period=pl.lit(1))]
    )
    out = skill_test(periods, period="period")
    assert out.filter(period=0)["n_events"].to_list() == [12, 12]
    assert out.filter(period=1).drop("period").equals(skill_test(table(whole)))


@pytest.mark.unit
def test_midp_with_ties() -> None:
    """With PnLs +1 and −1 the random PnL is 0 (a tie with the actual 0) when both signs agree, so
    about half the draws tie; ties count half in p = (gt + eq / 2) / N."""
    alice = result([(ALICE, 1, 1.0), (ALICE, 2, -1.0)])[ALICE]
    assert alice["eq"] == pytest.approx(N / 2, abs=50)
    assert alice["gt"] == pytest.approx(N / 4, abs=50)
    assert alice["p"] == (alice["gt"] + 0.5 * alice["eq"]) / N


@pytest.mark.unit
def test_zero_pnl_ties_every_draw() -> None:
    """An account whose every event PnL is 0 ties in all draws: p = 0.5."""
    alice = result([(ALICE, 1, 0.0), (ALICE, 2, 0.0)])[ALICE]
    assert (alice["gt"], alice["eq"], alice["p"]) == (0, N, 0.5)


@pytest.mark.unit
def test_pvalue_clipped() -> None:
    """With one positive event no draw is above, about half tie, and the mid-p near 0.25 is
    clipped to at least 2^-2; with 20 positive events only the draw keeping every sign ties, the
    mid-p is 0 and p is 2^-21."""
    one = result([(ALICE, 1, 5.0)])[ALICE]
    assert one["gt"] == 0
    assert one["p"] == max(0.5 * one["eq"] / N, 0.25)
    many = result([(ALICE, e, 1.0) for e in range(20)])[ALICE]
    assert (many["gt"], many["eq"], many["p"]) == (0, 0, 2.0**-21)


@pytest.mark.unit
def test_mirror_image() -> None:
    """Negating every event PnL of an account swaps the draws above and below its actual PnL, so
    its p-value becomes 1 − p."""
    rows = [(ALICE, e, float(e % 5 - 1.5)) for e in range(12)]
    alice = result(rows)[ALICE]
    mirror = result([(a, e, -x) for a, e, x in rows])[ALICE]
    assert mirror["eq"] == alice["eq"]
    assert mirror["gt"] == N - alice["gt"] - alice["eq"]
    assert mirror["p"] == pytest.approx(1 - alice["p"], abs=1e-12)


@pytest.mark.unit
def test_pvalue_correctly_rounded() -> None:
    """With a literal n_draws, as skill_test makes it, 950 of 1000 draws above is p = 0.95
    exactly, not the 0.9500000000000001 of a multiply by the reciprocal of 2000."""
    counts = pl.DataFrame({"n_events": [10], "gt": [950], "eq": [0]})
    assert counts.with_columns(n_draws=pl.lit(N)).select(pvalue()).item() == 0.95
    assert _true_divide([pl.Series([1900]), pl.Series([2000])]).to_list() == [0.95]
