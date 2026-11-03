"""Tests for pmskills.contracts."""

import re

import pytest

from pmskills.contracts import EXCHANGE_V3, EXCHANGES_V1, EXCHANGES_V2


@pytest.mark.unit
@pytest.mark.parametrize("address", [*EXCHANGES_V1, *EXCHANGES_V2])
def test_exchange_address_is_lowercase_hex(address: str) -> None:
    """eth_getLogs returns lower-case addresses; a mixed-case one would silently match no fill's
    taker, so no taker order would be flagged."""
    assert re.fullmatch(r"0x[0-9a-f]{40}", address)


@pytest.mark.unit
def test_exchange_v3_is_an_exchange_v2_contract() -> None:
    """ExchangeV3 fills are read with the exchange V2 ones and count as taker orders."""
    assert EXCHANGE_V3 in EXCHANGES_V2
