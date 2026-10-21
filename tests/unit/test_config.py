"""Tests for pmskills.config."""

import re

import pytest

from pmskills import config


@pytest.mark.unit
@pytest.mark.parametrize("address", [config.CTF_EXCHANGE, config.NEGRISK_EXCHANGE])
def test_exchange_address_is_lowercase_hex(address: str) -> None:
    """A mixed-case address would silently match no subgraph fill."""
    assert re.fullmatch(r"0x[0-9a-f]{40}", address)


@pytest.mark.unit
def test_cutoffs_are_ordered() -> None:
    """The skilled tail lies below the anti-skilled tail."""
    assert 0 < config.P_SKILLED < config.P_ANTI_SKILLED < 1
