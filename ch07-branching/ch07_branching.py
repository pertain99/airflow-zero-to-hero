"""Chapter 7 demo DAGs for branching, quality routing, and dynamic mapping."""
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.decorators import task, dag
from datetime import datetime
import random

# === DAG 1: Basic Branching ===
with DAG(
    "ch07_basic_branch",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["chapter7", "branching"],
) as dag1:
    
    def pick_branch(**ctx):
        from datetime import datetime
        day = datetime.now().weekday()
        return "weekday_task" if day < 5 else "weekend_task"
    
    branching = BranchPythonOperator(
        task_id="branching",
        python_callable=pick_branch,
    )
    weekday_task = EmptyOperator(task_id="weekday_task")
    weekend_task = EmptyOperator(task_id="weekend_task")
    done = EmptyOperator(task_id="done", trigger_rule="none_failed_min_one_success")
    
    branching >> [weekday_task, weekend_task] >> done


# === DAG 2: Quality Routing ===
with DAG(
    "ch07_quality_routing",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["chapter7", "branching"],
) as dag2:
    
    def assess(**ctx):
        return {"quality_score": 0.3}
    
    def route(**ctx):
        score = 0.3
        if score >= 0.9:
            return "load_clean_data"
        elif score >= 0.5:
            return "clean_and_fix"
        else:
            return "quarantine_batch"
    
    extract = PythonOperator(task_id="extract_orders", python_callable=assess)
    assess_q = PythonOperator(task_id="assess_quality", python_callable=assess)
    route_q = BranchPythonOperator(task_id="route_by_quality", python_callable=route)
    
    load_clean = EmptyOperator(task_id="load_clean_data")
    clean_fix = EmptyOperator(task_id="clean_and_fix")
    load_fixed = EmptyOperator(task_id="load_fixed_data")
    quarantine = EmptyOperator(task_id="quarantine_batch")
    
    report = EmptyOperator(task_id="generate_daily_report", trigger_rule="none_failed_min_one_success")
    summary = EmptyOperator(task_id="send_summary")
    
    extract >> assess_q >> route_q
    route_q >> load_clean >> report
    route_q >> clean_fix >> load_fixed >> report
    route_q >> quarantine >> report
    report >> summary


# === DAG 3: Dynamic Task Mapping ===
@dag(
    dag_id="ch07_dynamic_mapping",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["chapter7", "dynamic"],
)
def dynamic_mapping_dag():
    
    @task
    def setup_demo_files():
        return ["file_a.csv", "file_b.csv", "file_c.csv"]
    
    @task
    def list_files(files):
        return files
    
    @task
    def process_file(filename):
        return f"Processed {filename}"
    
    @task
    def summarize(results):
        return f"Done: {len(results)} files"
    
    files = setup_demo_files()
    file_list = list_files(files)
    processed = process_file.expand(filename=file_list)
    summarize(processed)

dynamic_mapping_dag()
