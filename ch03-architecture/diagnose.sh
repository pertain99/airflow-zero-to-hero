#!/bin/bash
# Quick diagnostic commands for Airflow architecture
docker compose exec scheduler airflow jobs check --job-type SchedulerJob
docker compose exec scheduler airflow dags list-import-errors
docker compose logs --tail 20
docker stats --no-stream
docker compose exec postgres psql -U airflow -d airflow -c \
  "SELECT relname, pg_size_pretty(pg_total_relation_size(relid)) FROM pg_stat_user_tables ORDER BY pg_total_relation_size(relid) DESC LIMIT 10;"
