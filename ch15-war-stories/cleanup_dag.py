"""Chapter 15: Production cleanup DAG for metadata maintenance."""
from airflow.decorators import dag, task
from datetime import datetime, timedelta

@dag(dag_id="airflow_maintenance_cleanup", schedule="0 3 * * 0",  # Sundays 3 AM
     start_date=datetime(2024, 1, 1), catchup=False, tags=["maintenance"])
def airflow_cleanup():

    @task
    def cleanup_logs():
        """Delete old task log files from disk."""
        import os, shutil
        log_base = "/opt/airflow/logs"
        cutoff = datetime.now() - timedelta(days=30)
        deleted = 0
        for dag_dir in os.listdir(log_base):
            dag_path = os.path.join(log_base, dag_dir)
            if not os.path.isdir(dag_path): continue
            for run_dir in os.listdir(dag_path):
                run_path = os.path.join(dag_path, run_dir)
                if os.path.getmtime(run_path) < cutoff.timestamp():
                    shutil.rmtree(run_path, ignore_errors=True)
                    deleted += 1
        print(f"🗑️ Deleted {deleted} old log directories")

    @task
    def cleanup_db():
        """Run airflow db clean."""
        import subprocess
        cutoff = (datetime.now() - timedelta(days=90)).strftime("%Y-%m-%d")
        result = subprocess.run(
            ["airflow", "db", "clean", "--clean-before-timestamp", cutoff, "-y"],
            capture_output=True, text=True)
        print(result.stdout)

    cleanup_logs() >> cleanup_db()

airflow_cleanup()
