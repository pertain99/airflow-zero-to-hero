#!/bin/bash
# Python virtual environment setup with Airflow for IDE support (Chapter 0)

cd ~/projects/airflow-in-action
python3 -m venv venv
source venv/bin/activate

pip install --upgrade pip

AIRFLOW_VERSION=2.8.1
PYTHON_VERSION="$(python3 --version | cut -d " " -f 2 | cut -d "." -f 1-2)"
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"

# Dev tools
pip install pytest black flake8 mypy pylint

# Verify
python3 -c "import airflow; print(f'Airflow {airflow.__version__} installed successfully!')"
