# Chapter 9: Testing

| File | Description |
|------|-------------|
| `pytest.ini` | Pytest configuration |
| `conftest.py` | Shared test fixtures |
| `sales_transforms.py` | Business logic module (testable) |
| `test_sales_transforms.py` | Unit tests for business logic |
| `test_dag_integrity.py` | DAG validation tests (copy this!) |
| `docker-compose.test.yml` | Test infrastructure (Postgres, MinIO) |
| `test_dags_ci.yml` | GitHub Actions CI/CD workflow |
