"""
StockPulse Cleanup DAG — removes old staging files and quality logs.
Schedule: Weekly on Sundays at midnight ET.
"""

from datetime import datetime, timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task


local_tz = pendulum.timezone("America/New_York")


@dag(
    dag_id="stockpulse_cleanup",
    schedule="0 0 * * 0",
    start_date=datetime(2025, 1, 5, tzinfo=local_tz),
    catchup=False,
    default_args={"owner": "stockpulse"},
    tags=["stockpulse", "maintenance"],
)
def stockpulse_cleanup():

    @task
    def clean_staging_files() -> int:
        """Delete staging JSON files older than 7 days."""
        staging_dir = Path("/opt/airflow/data/raw")
        if not staging_dir.exists():
            return 0

        cutoff = datetime.now() - timedelta(days=7)
        deleted = 0
        for f in staging_dir.glob("*.json"):
            if datetime.fromtimestamp(f.stat().st_mtime) < cutoff:
                f.unlink()
                deleted += 1
        print(f"🧹 Deleted {deleted} old staging files")
        return deleted

    @task
    def clean_old_quality_logs() -> int:
        """Delete quality check records older than 90 days."""
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        hook = PostgresHook(postgres_conn_id="stockpulse_postgres")
        result = hook.get_first(
            """
            WITH deleted AS (
                DELETE FROM quality.check_results
                WHERE checked_at < NOW() - INTERVAL '90 days'
                RETURNING *
            )
            SELECT COUNT(*) FROM deleted
            """
        )
        print(f"🧹 Deleted {result[0]} old quality check records")
        return result[0]

    clean_staging_files()
    clean_old_quality_logs()


stockpulse_cleanup()
