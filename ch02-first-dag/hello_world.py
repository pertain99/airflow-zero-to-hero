from airflow.sdk import DAG, task
from datetime import datetime

with DAG(
    dag_id="hello_world",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
) as dag:

    @task()
    def say_hello():
        print("Hello, Airflow! 🎉")

    @task()
    def say_goodbye():
        print("Goodbye, Airflow! 👋")

    say_hello() >> say_goodbye()
