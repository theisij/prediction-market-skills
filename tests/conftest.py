"""Shared pytest configuration for the pmskills test suite."""

import pytest


def pytest_configure(config: pytest.Config) -> None:
    """Register the test markers."""
    config.addinivalue_line("markers", "unit: Unit tests (fast, isolated)")
    config.addinivalue_line("markers", "integration: Integration tests (module interactions)")
    config.addinivalue_line("markers", "regression: Golden output regression tests")
