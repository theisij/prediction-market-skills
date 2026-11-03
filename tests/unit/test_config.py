"""Tests for pmskills.config."""

import pytest

from pmskills import config


@pytest.mark.unit
def test_cutoffs_are_ordered() -> None:
    """The skilled tail lies below 1/2 and the anti-skilled tail above, as `classify.p_below`
    requires."""
    assert 0 < config.P_SKILLED <= 0.5 <= config.P_ANTI_SKILLED < 1
