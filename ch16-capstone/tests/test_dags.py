"""DAG validation tests."""

import pytest
from airflow.models import DagBag


@pytest.fixture(scope="session")
def dagbag():
    return DagBag(dag_folder="dags/", include_examples=False)


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}, f"Import errors: {dagbag.import_errors}"


def test_expected_dags_exist(dagbag):
    expected = {"stockpulse_ingest", "stockpulse_transform",
                "stockpulse_validate", "stockpulse_cleanup"}
    missing = expected - set(dagbag.dag_ids)
    assert not missing, f"Missing DAGs: {missing}"


def test_ingest_dag_has_key_tasks(dagbag):
    dag = dagbag.get_dag("stockpulse_ingest")
    task_ids = {t.task_id for t in dag.tasks}
    assert "load_symbols" in task_ids
    assert "validate_ingestion" in task_ids


def test_all_stockpulse_dags_tagged(dagbag):
    for dag_id, dag in dagbag.dags.items():
        if "stockpulse" in dag_id:
            assert "stockpulse" in dag.tags, f"{dag_id} missing 'stockpulse' tag"


def test_all_stockpulse_dags_have_owner(dagbag):
    for dag_id, dag in dagbag.dags.items():
        if "stockpulse" in dag_id:
            assert dag.default_args.get("owner") == "stockpulse"
