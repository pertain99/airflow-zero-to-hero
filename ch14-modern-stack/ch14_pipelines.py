"""Chapter 14 demo DAGs for modern data stack patterns."""
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.decorators import task, dag, task_group
from datetime import datetime


# === DAG 1: dbt-style model DAG ===
with DAG(
    "ch14_dbt_models",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["chapter14", "dbt"],
) as dag1:
    
    # Simulate dbt model dependency tree
    stg_orders = EmptyOperator(task_id="stg_orders")
    stg_customers = EmptyOperator(task_id="stg_customers")
    stg_payments = EmptyOperator(task_id="stg_payments")
    
    int_orders = EmptyOperator(task_id="int_orders_enriched")
    int_customer_ltv = EmptyOperator(task_id="int_customer_ltv")
    
    fct_orders = EmptyOperator(task_id="fct_orders")
    dim_customers = EmptyOperator(task_id="dim_customers")
    
    stg_orders >> int_orders
    stg_customers >> [int_orders, int_customer_ltv]
    stg_payments >> int_orders
    int_orders >> fct_orders
    int_customer_ltv >> dim_customers


# === DAG 2: ML Pipeline with branching ===
with DAG(
    "ch14_ml_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["chapter14", "ml"],
) as dag2:
    
    def eval_branch(**ctx):
        return "promote_model"
    
    prepare_features = EmptyOperator(task_id="prepare_features")
    train_model = EmptyOperator(task_id="train_model")
    evaluate_model = BranchPythonOperator(
        task_id="evaluate_model",
        python_callable=eval_branch,
    )
    promote_model = EmptyOperator(task_id="promote_model")
    notify_poor = EmptyOperator(task_id="notify_poor_performance")
    deploy = EmptyOperator(task_id="deploy_to_serving", trigger_rule="none_failed_min_one_success")
    
    prepare_features >> train_model >> evaluate_model
    evaluate_model >> promote_model >> deploy
    evaluate_model >> notify_poor


# === DAG 3: Full modern data pipeline ===
@dag(
    dag_id="ch14_full_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["chapter14", "full"],
)
def full_pipeline():
    
    @task
    def extract_api():
        return "api_data"
    
    @task 
    def extract_db():
        return "db_data"
    
    @task
    def extract_files():
        return "file_data"
    
    @task_group(group_id="dbt_models")
    def dbt_transform():
        stg = EmptyOperator(task_id="staging")
        intermediate = EmptyOperator(task_id="intermediate")
        marts = EmptyOperator(task_id="marts")
        stg >> intermediate >> marts
    
    @task
    def ml_scoring(data):
        return "scored"
    
    api = extract_api()
    db = extract_db()
    files = extract_files()
    
    dbt = dbt_transform()
    [api, db, files] >> dbt
    
    score = ml_scoring(api)
    dbt >> score

full_pipeline()
