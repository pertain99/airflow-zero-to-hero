"""
StockPulse Transformation DAG
==============================
Transforms raw daily prices into analytical metrics using SQL window functions.

Schedule: Daily at 7:30 PM ET (30 min after ingestion)
"""

from datetime import datetime, timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.postgres.operators.postgres import PostgresOperator


local_tz = pendulum.timezone("America/New_York")


@dag(
    dag_id="stockpulse_transform",
    schedule="30 19 * * 1-5",
    start_date=datetime(2025, 1, 6, tzinfo=local_tz),
    catchup=False,
    default_args={
        "owner": "stockpulse",
        "retries": 2,
        "retry_delay": timedelta(minutes=3),
    },
    tags=["stockpulse", "transform"],
    doc_md=__doc__,
)
def stockpulse_transform():

    @task
    def check_raw_data_exists() -> bool:
        """Gate: only transform if fresh raw data exists."""
        hook = PostgresHook(postgres_conn_id="stockpulse_postgres")
        count = hook.get_first(
            """
            SELECT COUNT(DISTINCT symbol)
            FROM raw.daily_prices
            WHERE ingested_at > NOW() - INTERVAL '2 hours'
            """
        )[0]

        if count == 0:
            raise ValueError(
                "❌ No recently ingested data found. "
                "Has stockpulse_ingest run successfully?"
            )
        print(f"✅ Found recent data for {count} symbols")
        return True

    transform_metrics = PostgresOperator(
        task_id="transform_daily_metrics",
        postgres_conn_id="stockpulse_postgres",
        sql="""
            INSERT INTO analytics.daily_metrics (
                symbol, trade_date, close_price, daily_return,
                ma_7, ma_30, volatility_30,
                volume, avg_volume_30, volume_ratio
            )
            SELECT
                p.symbol,
                p.trade_date,
                p.close_price,

                CASE
                    WHEN LAG(p.close_price) OVER w IS NOT NULL
                    THEN (p.close_price - LAG(p.close_price) OVER w)
                          / LAG(p.close_price) OVER w
                    ELSE NULL
                END AS daily_return,

                AVG(p.close_price) OVER (
                    PARTITION BY p.symbol ORDER BY p.trade_date
                    ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
                ) AS ma_7,

                AVG(p.close_price) OVER (
                    PARTITION BY p.symbol ORDER BY p.trade_date
                    ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
                ) AS ma_30,

                STDDEV(
                    (p.close_price - LAG(p.close_price) OVER w)
                    / NULLIF(LAG(p.close_price) OVER w, 0)
                ) OVER (
                    PARTITION BY p.symbol ORDER BY p.trade_date
                    ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
                ) AS volatility_30,

                p.volume,

                AVG(p.volume) OVER (
                    PARTITION BY p.symbol ORDER BY p.trade_date
                    ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
                ) AS avg_volume_30,

                CASE
                    WHEN AVG(p.volume) OVER (
                        PARTITION BY p.symbol ORDER BY p.trade_date
                        ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
                    ) > 0
                    THEN p.volume::NUMERIC / AVG(p.volume) OVER (
                        PARTITION BY p.symbol ORDER BY p.trade_date
                        ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
                    )
                    ELSE NULL
                END AS volume_ratio

            FROM raw.daily_prices p
            WINDOW w AS (PARTITION BY p.symbol ORDER BY p.trade_date)

            ON CONFLICT (symbol, trade_date) DO UPDATE SET
                close_price   = EXCLUDED.close_price,
                daily_return  = EXCLUDED.daily_return,
                ma_7          = EXCLUDED.ma_7,
                ma_30         = EXCLUDED.ma_30,
                volatility_30 = EXCLUDED.volatility_30,
                volume        = EXCLUDED.volume,
                avg_volume_30 = EXCLUDED.avg_volume_30,
                volume_ratio  = EXCLUDED.volume_ratio,
                updated_at    = NOW();
        """,
    )

    @task
    def validate_transform():
        """Verify transformation produced output."""
        hook = PostgresHook(postgres_conn_id="stockpulse_postgres")

        metrics_count = hook.get_first(
            "SELECT COUNT(*) FROM analytics.daily_metrics "
            "WHERE updated_at > NOW() - INTERVAL '2 hours'"
        )[0]

        if metrics_count == 0:
            raise ValueError("❌ No metrics were produced by transformation!")

        print(f"✅ Transform validation passed. {metrics_count} metrics updated.")

    check_raw_data_exists() >> transform_metrics >> validate_transform()


stockpulse_transform()
