"""
Custom Alpha Vantage operator for StockPulse.
Handles API calls, rate limiting, and response parsing.
"""

import json
import os
from typing import Any

import requests
from airflow.models import BaseOperator, Variable
from airflow.utils.context import Context


class AlphaVantageDailyOperator(BaseOperator):
    """
    Fetches daily stock prices from Alpha Vantage API.

    :param symbol: Stock ticker symbol (e.g., "AAPL"). Templatable.
    :param output_path: Directory for staged JSON files.
    :param full_output: If True, fetch full history. False = last 100 days.
    """

    template_fields = ("symbol",)

    def __init__(
        self,
        symbol: str,
        output_path: str = "/opt/airflow/data/raw",
        full_output: bool = False,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.symbol = symbol
        self.output_path = output_path
        self.full_output = full_output

    def execute(self, context: Context) -> str:
        api_key = Variable.get("ALPHA_VANTAGE_API_KEY")

        output_size = "full" if self.full_output else "compact"
        url = (
            f"https://www.alphavantage.co/query"
            f"?function=TIME_SERIES_DAILY"
            f"&symbol={self.symbol}"
            f"&outputsize={output_size}"
            f"&apikey={api_key}"
        )

        self.log.info(f"Fetching daily prices for {self.symbol}")
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()

        # Handle API-specific errors (Alpha Vantage returns 200 OK even on errors)
        if "Error Message" in data:
            raise ValueError(f"API error for {self.symbol}: {data['Error Message']}")
        if "Note" in data:
            raise ValueError(f"API rate limit hit: {data['Note']}")
        if "Time Series (Daily)" not in data:
            raise ValueError(
                f"Unexpected API response for {self.symbol}. "
                f"Keys returned: {list(data.keys())}"
            )

        # Parse into clean records
        time_series = data["Time Series (Daily)"]
        records = []
        for date_str, values in time_series.items():
            records.append({
                "symbol": self.symbol,
                "trade_date": date_str,
                "open_price": float(values["1. open"]),
                "high_price": float(values["2. high"]),
                "low_price": float(values["3. low"]),
                "close_price": float(values["4. close"]),
                "volume": int(values["5. volume"]),
            })

        self.log.info(f"Parsed {len(records)} daily records for {self.symbol}")

        # Write to staging file, return the PATH (not the data!)
        os.makedirs(self.output_path, exist_ok=True)
        logical_date = context["logical_date"].strftime("%Y-%m-%d")
        file_path = f"{self.output_path}/{self.symbol}_{logical_date}.json"

        with open(file_path, "w") as f:
            json.dump(records, f, indent=2)

        self.log.info(f"Staged to {file_path}")
        return file_path  # Only the path goes into XCom
