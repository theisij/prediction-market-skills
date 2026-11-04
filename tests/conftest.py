"""Shared pytest configuration for the pmskills test suite."""

import pytest

from pmskills.config import BUILD_VERSIONS


def pytest_configure(config: pytest.Config) -> None:
    """Register the test markers."""
    config.addinivalue_line("markers", "unit: Unit tests (fast, isolated)")
    config.addinivalue_line("markers", "integration: Integration tests (module interactions)")
    config.addinivalue_line("markers", "regression: Golden output regression tests")


@pytest.fixture(autouse=True)
def code_versions_one(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every layer at code version 1, the version of data with no marker, so a bump in
    `config.BUILD_VERSIONS` does not change what the tests of the rebuild markers see."""
    for layer in BUILD_VERSIONS:
        monkeypatch.setitem(BUILD_VERSIONS, layer, 1)
