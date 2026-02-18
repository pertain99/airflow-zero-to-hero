#!/bin/bash
# Airflow Quick Setup Script (from Chapter 0/1)

mkdir -p airflow-zero-to-hero
cd airflow-zero-to-hero

# Download Docker Compose file
curl -LfO 'https://airflow.apache.org/docs/apache-airflow/3.0.1/docker-compose.yaml'

# Create directories
mkdir -p ./dags ./logs ./plugins ./config
echo -e "AIRFLOW_UID=$(id -u)" > .env

# Initialize database
docker compose up airflow-init

# Start all services
docker compose up -d

echo ""
echo "Airflow is starting! Wait 30-60 seconds, then:"
echo "  Open http://localhost:8080"
echo "  Login: airflow / airflow"
echo ""
echo "Useful commands:"
echo "  docker compose ps              # Check status"
echo "  docker compose logs -f         # Follow logs"
echo "  docker compose stop            # Stop (keep data)"
echo "  docker compose down            # Stop + remove containers"
echo "  docker compose down -v         # Nuclear: remove everything"
