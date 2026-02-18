#!/bin/bash
# Chapter 3: Architecture Exploration Commands

echo "=== Step 1: Check Webserver ==="
docker compose exec webserver bash -c "ps aux"

echo "=== Step 2: Check Scheduler ==="
docker compose exec scheduler bash -c "ps aux"
docker compose exec scheduler airflow dags report

echo "=== Step 3: Peek at Metadata DB ==="
docker compose exec postgres psql -U airflow -d airflow -c "
SELECT dag_id, is_paused, schedule_interval FROM dag ORDER BY dag_id;
SELECT dag_id, run_id, state, start_date FROM dag_run ORDER BY start_date DESC LIMIT 10;
SELECT dag_id, task_id, state, duration FROM task_instance ORDER BY start_date DESC LIMIT 20;
"

echo "=== Step 4: Check Redis (CeleryExecutor) ==="
docker compose exec redis redis-cli PING
docker compose exec redis redis-cli LLEN celery

echo "=== Step 5: Resource Usage ==="
docker stats --no-stream

echo "=== Step 6: CLI Health Checks ==="
docker compose exec scheduler airflow jobs check --job-type SchedulerJob
docker compose exec scheduler airflow dags list-import-errors
docker compose exec scheduler airflow config get-value core executor
