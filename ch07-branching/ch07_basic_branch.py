"""Basic Branching Demo — Routes execution based on day of week."""
from datetime import datetime
from airflow.decorators import dag, task
from airflow.operators.python import BranchPythonOperator
from airflow.operators.empty import EmptyOperator

@dag(dag_id="ch07_basic_branch", schedule="@daily", start_date=datetime(2026, 1, 1),
     catchup=False, tags=["chapter-7", "branching"])
def ch07_basic_branch():
    def _pick_branch(**context):
        day = context["logical_date"].weekday()
        if day >= 5: return "weekend_task"
        else: return "weekday_task"

    branching = BranchPythonOperator(task_id="branching", python_callable=_pick_branch)
    weekend = EmptyOperator(task_id="weekend_task")
    weekday = EmptyOperator(task_id="weekday_task")
    done = EmptyOperator(task_id="done", trigger_rule="none_failed_min_one_success")
    branching >> [weekend, weekday] >> done

ch07_basic_branch()
