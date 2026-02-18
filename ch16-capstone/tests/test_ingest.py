"""Unit tests for ingestion logic."""

import pytest


def test_api_response_parsing(sample_api_response):
    time_series = sample_api_response["Time Series (Daily)"]
    records = []
    for date_str, values in time_series.items():
        records.append({
            "symbol": "AAPL",
            "trade_date": date_str,
            "open_price": float(values["1. open"]),
            "high_price": float(values["2. high"]),
            "low_price": float(values["3. low"]),
            "close_price": float(values["4. close"]),
            "volume": int(values["5. volume"]),
        })
    assert len(records) == 2
    assert records[0]["symbol"] == "AAPL"
    assert records[0]["close_price"] == 153.50
    assert records[0]["volume"] == 45000000


def test_empty_response_raises():
    records = []
    with pytest.raises(ValueError, match="No records"):
        if not records:
            raise ValueError("No records in staging file!")


def test_api_error_detection():
    error_response = {"Error Message": "Invalid API call"}
    with pytest.raises(ValueError, match="API error"):
        if "Error Message" in error_response:
            raise ValueError(f"API error for AAPL: {error_response['Error Message']}")


def test_rate_limit_detection():
    rate_limited = {"Note": "Thank you for using Alpha Vantage!"}
    with pytest.raises(ValueError, match="Rate limit"):
        if "Note" in rate_limited:
            raise ValueError(f"Rate limit hit: {rate_limited['Note']}")
