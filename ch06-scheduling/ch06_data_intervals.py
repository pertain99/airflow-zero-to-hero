"""Chapter 6: Data Intervals demonstration."""
from airflow.decorators import dag, task
from datetime import datetime

@dag(dag_id="ch06_data_intervals", start_date=datetime(2026, 2, 15),
     schedule="@daily", catchup=True, max_active_runs=1, tags=["chapter-6"])
def ch06_data_intervals():
    @task()
    def show_dates(**kwargs):
        print(f"Processing data FOR {kwargs['ds']}")
        print(f"But RUNNING on/after {kwargs['data_interval_end']}")
    show_dates()
ch06_data_intervals()
