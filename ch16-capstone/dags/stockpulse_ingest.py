"""
StockPulse Ingestion DAG
========================
Fetches daily stock prices from Alpha Vantage and loads into raw schema.

Schedule: Daily at 7 PM ET (after market close + data availability lag)
Pipeline: load_symbols → fetch_stock_data (x5 mapped) → load_to_warehouse (x5 mapped) → validate_ingestion
"""

import json
import time
from datetime import datetime, timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


local_tz = pendulum.timezone("America/New_York")
SCHEDULE = "0 19 * * 1-5"  # 7 PM ET weekdays


@dag(
    dag_id="stockpulse_ingest",
    schedule=SCHEDULE,
    start_date=datetime(2025, 1, 6, tzinfo=local_tz),
    catchup=False,
    default_args={
        "owner": "stockpulse",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "retry_exponential_backoff": True,
    },
    tags=["stockpulse", "ingest"],
    doc_md=__doc__,
    max_active_runs=1,
)
def stockpulse_ingest():

    @task
    def load_symbols() -> list[str]:
        """Read stock symbols from config file."""
        config_path = Path("/opt/airflow/include/config/symbols.json")
        with open(config_path) as f:
            config = json.load(f)
        symbols = config["symbols"]
        print(f"Loaded {len(symbols)} symbols: {symbols}")
        return symbols

    @task
    def fetch_stock_data(symbol: str, **context) -> str:
        """Fetch daily prices for one symbol. Returns staged file path."""
        import requests
        from airflow.models import Variable

        api_key = Variable.get("ALPHA_VANTAGE_API_KEY")
        url = (
            f"https://www.alphavantage.co/query"
            f"?function=TIME_SERIES_DAILY"
            f"&symbol={symbol}"
            f"&outputsize=compact"
            f"&apikey={api_key}"
        )

        time.sleep(15)  # Rate limiting: 4 calls/min (under 5/min limit)

        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()

        if "Error Message" in data:
            raise ValueError(f"API error for {symbol}: {data['Error Message']}")
        if "Note" in data:
            raise ValueError(f"Rate limit hit: {data['Note']}")
        if "Time Series (Daily)" not in data:
            raise ValueError(f"Unexpected response for {symbol}: {list(data.keys())}")

        time_series = data["Time Series (Daily)"]
        records = []
        for date_str, values in time_series.items():
            records.append({
                "symbol": symbol,
                "trade_date": date_str,
                "open_price": float(values["1. open"]),
                "high_price": float(values["2. high"]),
                "low_price": float(values["3. low"]),
                "close_price": float(values["4. close"]),
                "volume": int(values["5. volume"]),
            })

        logical_date = context["logical_date"].strftime("%Y-%m-%d")
        staging_dir = Path("/opt/airflow/data/raw")
        staging_dir.mkdir(parents=True, exist_ok=True)
        file_path = str(staging_dir / f"{symbol}_{logical_date}.json")

        with open(file_path, "w") as f:
            json.dump(records, f, indent=2)

        print(f"✅ Fetched {len(records)} records for {symbol} → {file_path}")
        return file_path

    @task
    def load_to_warehouse(file_path: str) -> dict:
        """Load staged JSON into raw.daily_prices with upsert."""
        with open(file_path) as f:
            records = json.load(f)

        if not records:
            raise ValueError(f"❌ No records in {file_path}!")

        hook = PostgresHook(postgres_conn_id="stockpulse_postgres")

        inserted = 0
        skipped = 0
        for record in records:
            try:
                hook.run(
                    """
                    INSERT INTO raw.daily_prices
                        (symbol, trade_date, open_price, high_price,
                         low_price, close_price, volume)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (symbol, trade_date) DO UPDATE SET
                        open_price  = EXCLUDED.open_price,
                        high_price  = EXCLUDED.high_price,
                        low_price   = EXCLUDED.low_price,
                        close_price = EXCLUDED.close_price,
                        volume      = EXCLUDED.volume,
                        ingested_at = NOW()
                    """,
                    parameters=(
                        record["symbol"],
                        record["trade_date"],
                        record["open_price"],
                        record["high_price"],
                        record["low_price"],
                        record["close_price"],
                        record["volume"],
                    ),
                )
                inserted += 1
            except Exception as e:
                print(f"Error inserting {record}: {e}")
                skipped += 1

        result = {"file": file_path, "inserted": inserted, "skipped": skipped}
        print(f"✅ Loaded: {result}")
        return result

    @task
    def validate_ingestion(results: list[dict]) -> None:
        """Validate ingestion produced reasonable results."""
        total_inserted = sum(r["inserted"] for r in results)
        total_skipped = sum(r["skipped"] for r in results)

        print(f"📊 Ingestion summary: {total_inserted} inserted, {total_skipped} skipped")

        if total_inserted == 0:
            raise ValueError("❌ ZERO records inserted! Check API key and symbol config.")

        if total_skipped > total_inserted * 0.1:
            print(f"⚠️ Warning: {total_skipped} skipped records (>10% of total)")

        hook = PostgresHook(postgres_conn_id="stockpulse_postgres")
        row_count = hook.get_first(
            "SELECT COUNT(*) FROM raw.daily_prices "
            "WHERE ingested_at > NOW() - INTERVAL '1 hour'"
        )[0]

        print(f"✅ Validation passed. {row_count} recent rows in warehouse.")

    # Wire the DAG
    symbols = load_symbols()
    staged_files = fetch_stock_data.expand(symbol=symbols)     # Dynamic mapping!
    load_results = load_to_warehouse.expand(file_path=staged_files)
    validate_ingestion(load_results)


stockpulse_ingest()
