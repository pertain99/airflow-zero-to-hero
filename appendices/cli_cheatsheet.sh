#!/bin/bash
# Appendix A: Airflow CLI Quick Reference

# === DAG Management ===
airflow dags list
airflow dags trigger my_dag
airflow dags trigger my_dag -c '{"key":"val"}'
airflow dags test my_dag 2024-01-01
airflow dags pause my_dag
airflow dags unpause my_dag
airflow dags backfill my_dag -s 2024-01-01 -e 2024-01-31

# === Task Management ===
airflow tasks list my_dag
airflow tasks test my_dag my_task 2024-01-01
airflow tasks run my_dag my_task 2024-01-01
airflow tasks clear my_dag -s 2024-01-01 -e 2024-01-31
airflow tasks failed-deps my_dag my_task 2024-01-01

# === Database ===
airflow db init
airflow db migrate
airflow db check
# airflow db reset  # ☠️ NEVER in production
airflow db clean --clean-before-timestamp 2025-01-01

# === Connections ===
airflow connections list
airflow connections add 'my_conn' --conn-type postgres --conn-host localhost
airflow connections export connections.json
airflow connections import connections.json

# === Variables ===
airflow variables list
airflow variables set my_var my_value
airflow variables get my_var

# === Users ===
airflow users create --username admin --password admin --firstname Admin --lastname User --role Admin --email admin@example.com

# === Diagnostics ===
airflow version
airflow info
airflow jobs check --job-type SchedulerJob
airflow dags list-import-errors
airflow config get-value core executor
