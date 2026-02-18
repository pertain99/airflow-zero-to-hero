"""Shared test fixtures for StockPulse test suite."""

import pytest
from unittest.mock import MagicMock


@pytest.fixture
def mock_postgres_hook(monkeypatch):
    mock_hook = MagicMock()
    mock_hook.get_first.return_value = (100,)
    mock_hook.get_records.return_value = []
    monkeypatch.setattr(
        "airflow.providers.postgres.hooks.postgres.PostgresHook",
        lambda **kwargs: mock_hook,
    )
    return mock_hook


@pytest.fixture
def sample_api_response():
    return {
        "Meta Data": {"1. Information": "Daily Prices", "2. Symbol": "AAPL"},
        "Time Series (Daily)": {
            "2025-01-15": {
                "1. open": "150.00", "2. high": "155.00",
                "3. low": "149.00", "4. close": "153.50", "5. volume": "45000000",
            },
            "2025-01-14": {
                "1. open": "148.00", "2. high": "151.00",
                "3. low": "147.50", "4. close": "150.00", "5. volume": "38000000",
            },
        },
    }
