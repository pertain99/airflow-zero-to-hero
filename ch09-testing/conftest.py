"""tests/conftest.py — Shared test fixtures."""
import os, sys, pytest
from unittest.mock import MagicMock
from pendulum import datetime

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))

@pytest.fixture(scope="session")
def dagbag():
    from airflow.models import DagBag
    dags_folder = os.path.join(os.path.dirname(__file__), "..", "dags")
    return DagBag(dag_folder=dags_folder, include_examples=False)

@pytest.fixture
def airflow_context():
    return {
        "ds": "2024-06-15", "ds_nodash": "20240615",
        "logical_date": datetime(2024, 6, 15),
        "data_interval_start": datetime(2024, 6, 15),
        "data_interval_end": datetime(2024, 6, 16),
        "dag_run": MagicMock(run_id="manual__2024-06-15T00:00:00+00:00", conf={}),
        "task_instance": MagicMock(task_id="my_task", dag_id="my_dag", try_number=1),
        "params": {},
    }

@pytest.fixture
def sample_sales_records():
    from datetime import datetime as dt
    return [
        {"amount": 500, "exchange_rate": 1.0, "tax_region": "nyc", "date": dt(2024, 6, 15), "customer_id": "C001"},
        {"amount": 15000, "exchange_rate": 1.35, "tax_region": "la", "date": dt(2024, 6, 15), "customer_id": "C002"},
        {"amount": -50, "exchange_rate": 1.0, "tax_region": "chicago", "date": dt(2024, 6, 15), "customer_id": "C003"},
        {"amount": 0, "exchange_rate": 1.0, "tax_region": "default", "date": dt(2024, 6, 15), "customer_id": "C004"},
    ]
