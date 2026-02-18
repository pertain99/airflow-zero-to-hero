"""Chapter 11: Metadata cleanup DAG."""
from airflow.decorators import dag, task
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta

@dag(schedule='@weekly', start_date=days_ago(1), catchup=False, tags=['maintenance'])
def cleanup_metadata_db():
    @task
    def cleanup_old_data():
        from airflow.models import XCom, Log
        from airflow.utils.session import create_session
        cutoff = datetime.now() - timedelta(days=90)
        with create_session() as session:
            deleted = session.query(XCom).filter(XCom.execution_date < cutoff).delete(synchronize_session=False)
            print(f"Deleted {deleted} old XCom entries")
            deleted = session.query(Log).filter(Log.dttm < cutoff).delete(synchronize_session=False)
            print(f"Deleted {deleted} old log entries")
            session.commit()
    cleanup_old_data()

cleanup_metadata_db()
