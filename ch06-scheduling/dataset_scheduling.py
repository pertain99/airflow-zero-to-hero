"""Chapter 6: Dataset-driven scheduling example."""
from airflow.decorators import dag, task
from airflow.datasets import Dataset
from datetime import datetime

sales_data = Dataset("file:///tmp/sales.csv")

@dag(schedule="@daily", start_date=datetime(2026, 1, 1), catchup=False)
def producer():
    @task(outlets=[sales_data])
    def generate_sales():
        print("✅ Wrote sales data")
    generate_sales()
producer()

@dag(schedule=[sales_data], start_date=datetime(2026, 1, 1), catchup=False)
def consumer():
    @task()
    def process_sales():
        print("📊 Processing sales data")
    process_sales()
consumer()
