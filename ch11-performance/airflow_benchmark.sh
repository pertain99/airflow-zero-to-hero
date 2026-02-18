#!/bin/bash
# Chapter 11: Airflow Performance Benchmark Script
echo "=== Airflow Performance Benchmark ==="
echo "Timestamp: $(date -u +%Y-%m-%dT%H:%M:%SZ)"

echo ""
echo "--- DAG File Count ---"
find /opt/airflow/dags -name '*.py' | wc -l

echo ""
echo "--- Metadata Database Size ---"
psql -h ${AIRFLOW_DB_HOST:-localhost} -U airflow -d airflow -c "
  SELECT pg_size_pretty(pg_database_size('airflow')) AS db_size;
  SELECT 'task_instance' AS tbl, COUNT(*) FROM task_instance
  UNION ALL SELECT 'dag_run', COUNT(*) FROM dag_run
  UNION ALL SELECT 'xcom', COUNT(*) FROM xcom
  UNION ALL SELECT 'log', COUNT(*) FROM log
  ORDER BY 2 DESC;
"

echo ""
echo "--- Active Workers / Slots ---"
airflow pools list 2>/dev/null

echo ""
echo "=== End Benchmark ==="
