"""
StockPulse Data Quality DAG
============================
Runs comprehensive data quality checks and logs results to quality.check_results.

Schedule: Daily at 8 PM ET (after ingest + transform complete)
"""

from datetime import datetime, timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


local_tz = pendulum.timezone("America/New_York")


@dag(
    dag_id="stockpulse_validate",
    schedule="0 20 * * 1-5",
    start_date=datetime(2025, 1, 6, tzinfo=local_tz),
    catchup=False,
    default_args={
        "owner": "stockpulse",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["stockpulse", "quality"],
    doc_md=__doc__,
)
def stockpulse_validate():

    @task
    def check_freshness() -> dict:
        """Was data actually updated today?"""
        hook = PostgresHook(postgres_conn_id="stockpulse_postgres")
        result = hook.get_first(
            """
            SELECT COUNT(DISTINCT symbol) as symbols_updated,
                   MAX(ingested_at) as last_ingest
            FROM raw.daily_prices
            WHERE ingested_at > CURRENT_DATE
            """
        )

        symbols_updated, last_ingest = result[0], result[1]
        status = "PASS" if symbols_updated >= 5 else "FAIL"
        details = f"{symbols_updated} symbols updated, last ingest: {last_ingest}"

        hook.run(
            "INSERT INTO quality.check_results "
            "(check_name, check_date, status, details) "
            "VALUES ('freshness', CURRENT_DATE, %s, %s)",
            parameters=(status, details),
        )

        if status == "FAIL":
            raise ValueError(f"❌ Freshness check failed: {details}")
        print(f"✅ Freshness: {details}")
        return {"check": "freshness", "status": status}

    @task
    def check_completeness() -> dict:
        """Are all expected symbols present?"""
        hook = PostgresHook(postgres_conn_id="stockpulse_postgres")
        missing_rows = hook.get_records(
            """
            WITH expected AS (
                SELECT unnest(ARRAY['AAPL','GOOGL','MSFT','AMZN','TSLA']) AS symbol
            ),
            actual AS (
                SELECT DISTINCT symbol FROM raw.daily_prices
                WHERE trade_date = (SELECT MAX(trade_date) FROM raw.daily_prices)
            )
            SELECT e.symbol FROM expected e
            LEFT JOIN actual a ON e.symbol = a.symbol
            WHERE a.symbol IS NULL
            """
        )

        missing = [r[0] for r in missing_rows]
        status = "PASS" if not missing else "FAIL"
        details = f"Missing: {missing}" if missing else "All symbols present"

        hook.run(
            "INSERT INTO quality.check_results "
            "(check_name, check_date, status, details) "
            "VALUES ('completeness', CURRENT_DATE, %s, %s)",
            parameters=(status, details),
        )

        if status == "FAIL":
            raise ValueError(f"❌ Completeness check failed: {details}")
        print(f"✅ Completeness: {details}")
        return {"check": "completeness", "status": status}

    @task
    def check_anomalies() -> dict:
        """Flag unusual price moves or volume spikes."""
        hook = PostgresHook(postgres_conn_id="stockpulse_postgres")
        anomalies = hook.get_records(
            """
            SELECT symbol, trade_date, daily_return, volume_ratio
            FROM analytics.daily_metrics
            WHERE trade_date = (SELECT MAX(trade_date) FROM analytics.daily_metrics)
            AND (ABS(daily_return) > 0.10 OR volume_ratio > 3.0)
            """
        )

        status = "WARN" if anomalies else "PASS"
        if anomalies:
            parts = []
            for sym, dt, ret, vol in anomalies:
                flags = []
                if ret and abs(ret) > 0.10:
                    flags.append(f"return={ret:.2%}")
                if vol and vol > 3.0:
                    flags.append(f"vol_ratio={vol:.1f}x")
                parts.append(f"{sym}: {', '.join(flags)}")
            details = "Anomalies: " + "; ".join(parts)
        else:
            details = "No anomalies detected"

        hook.run(
            "INSERT INTO quality.check_results "
            "(check_name, check_date, status, details) "
            "VALUES ('anomalies', CURRENT_DATE, %s, %s)",
            parameters=(status, details),
        )

        print(f"{'⚠️' if anomalies else '✅'} {details}")
        return {"check": "anomalies", "status": status, "details": details}

    @task
    def check_price_sanity() -> dict:
        """Are prices physically possible?"""
        hook = PostgresHook(postgres_conn_id="stockpulse_postgres")
        insane = hook.get_records(
            """
            SELECT symbol, trade_date, close_price, volume
            FROM raw.daily_prices
            WHERE trade_date = (SELECT MAX(trade_date) FROM raw.daily_prices)
            AND (close_price <= 0 OR close_price > 50000
                 OR volume < 0 OR open_price > high_price * 1.001
                 OR low_price > close_price * 1.001)
            """
        )

        status = "PASS" if not insane else "FAIL"
        details = f"{len(insane)} insane records found" if insane else "All prices sane"

        hook.run(
            "INSERT INTO quality.check_results "
            "(check_name, check_date, status, details) "
            "VALUES ('price_sanity', CURRENT_DATE, %s, %s)",
            parameters=(status, details),
        )

        if status == "FAIL":
            raise ValueError(f"❌ Price sanity failed: {details}")
        print(f"✅ Price sanity: {details}")
        return {"check": "price_sanity", "status": status}

    @task
    def generate_quality_report(results: list[dict]):
        """Summary of all quality checks."""
        print("\n" + "=" * 60)
        print("📊 STOCKPULSE DAILY QUALITY REPORT")
        print("=" * 60)

        all_passed = True
        for r in results:
            icon = {"PASS": "✅", "WARN": "⚠️", "FAIL": "❌"}.get(r["status"], "❓")
            print(f"  {icon} {r['check']}: {r['status']}")
            if r["status"] == "FAIL":
                all_passed = False

        print("=" * 60)
        if not all_passed:
            print("🚨 QUALITY ISSUES DETECTED")
        else:
            print("🎉 All quality checks passed!")

    # Run all checks in PARALLEL, then summarize
    results = [
        check_freshness(),
        check_completeness(),
        check_anomalies(),
        check_price_sanity(),
    ]
    generate_quality_report(results)


stockpulse_validate()
