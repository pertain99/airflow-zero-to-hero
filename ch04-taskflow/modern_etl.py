"""
Chapter 4: TaskFlow API — Modern ETL example.
Demonstrates @dag, @task decorators and automatic XCom.
"""
from airflow.decorators import dag, task
from datetime import datetime

@dag(schedule='@daily', start_date=datetime(2024, 1, 1), catchup=False)
def modern_etl():

    @task
    def extract():
        return {"users": 100, "revenue": 5000}

    @task
    def transform(raw_data: dict):
        return {"users": raw_data["users"],
                "revenue_per_user": raw_data["revenue"] / raw_data["users"]}

    @task
    def load(data: dict):
        print(f"Loading: {data}")

    raw = extract()
    transformed = transform(raw)
    load(transformed)

modern_etl()
