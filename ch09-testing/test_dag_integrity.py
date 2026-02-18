"""tests/test_dag_integrity.py — THE most important test."""
import os, pytest
from airflow.models import DagBag

DAGS_FOLDER = os.path.join(os.path.dirname(__file__), "..", "dags")

@pytest.fixture(scope="session")
def dagbag():
    return DagBag(dag_folder=DAGS_FOLDER, include_examples=False)

def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}, f"DAG import errors: {dagbag.import_errors}"

def test_dagbag_not_empty(dagbag):
    assert len(dagbag.dags) > 0, "No DAGs found!"
