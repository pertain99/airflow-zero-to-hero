from airflow.sdk import DAG, task
from datetime import datetime, timedelta

with DAG(
    dag_id="risky_dag",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["tutorial", "testing"],
) as dag:

    @task()
    def step_one():
        print("Step one: all good! ✅")

    @task(retries=3, retry_delay=timedelta(seconds=10))
    def risky_task():
        """This task fails 50% of the time, but retries!"""
        import random
        if random.random() < 0.5:
            raise Exception("💥 Boom! Random failure!")
        print("🎲 Got lucky this time!")

    @task()
    def step_three():
        print("Step three: made it! 🎉")

    step_one() >> risky_task() >> step_three()
