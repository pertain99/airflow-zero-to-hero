"""Programmatic DAG Generation — one ETL DAG per client."""
from airflow.decorators import dag, task
from datetime import datetime

CLIENT_CONFIG = [
    {"client": "acme_corp", "schedule": "@daily", "source_db": "acme_prod"},
    {"client": "globex", "schedule": "@hourly", "source_db": "globex_prod"},
    {"client": "initech", "schedule": "0 6 * * MON", "source_db": "initech_prod"},
]

def create_client_dag(config: dict):
    client = config["client"]
    @dag(dag_id=f"etl_{client}", schedule=config["schedule"],
         start_date=datetime(2026, 1, 1), catchup=False, tags=["client-etl", client])
    def client_etl():
        @task
        def extract():
            print(f"Extracting from {config['source_db']}")
            return {"rows": 1000}
        @task
        def transform(data: dict):
            print(f"Transforming {data['rows']} rows for {client}")
            return data
        @task
        def load(data: dict):
            print(f"Loading {data['rows']} rows to {client}_warehouse")
        load(transform(extract()))
    return client_etl()

for client_config in CLIENT_CONFIG:
    globals()[f"etl_{client_config['client']}"] = create_client_dag(client_config)
