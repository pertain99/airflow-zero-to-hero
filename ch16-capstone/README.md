# Chapter 16: StockPulse — Capstone Project 📈

A production-grade stock market data platform built with Apache Airflow.

## Quick Start

```bash
cp .env.example .env   # Add your Alpha Vantage API key
make init              # Initialize Airflow
make up                # Start everything
```

- **Airflow UI:** http://localhost:8080 (admin/admin)
- **Dashboard:** http://localhost:8501

## Project Structure

```
ch16-capstone/
├── dags/
│   ├── stockpulse_ingest.py      # Fetch stock data from Alpha Vantage
│   ├── stockpulse_transform.py   # SQL window function analytics
│   ├── stockpulse_validate.py    # 4 data quality checks
│   └── stockpulse_cleanup.py     # Weekly maintenance
├── plugins/operators/
│   └── alpha_vantage.py          # Custom Alpha Vantage operator
├── include/
│   ├── sql/create_tables.sql     # Database schema (3 schemas)
│   └── config/symbols.json       # Stock ticker configuration
├── dashboard/
│   ├── app.py                    # Streamlit dashboard
│   ├── Dockerfile
│   └── requirements.txt
├── tests/
│   ├── conftest.py               # Shared fixtures
│   ├── test_dags.py              # DAG validation tests
│   ├── test_ingest.py            # Ingestion unit tests
│   └── test_transform.py         # Transform unit tests
├── docker-compose.yml            # 5 services
├── Makefile                      # 8 commands
└── .env.example
```

## Makefile Commands

| Command | Description |
|---------|-------------|
| `make init` | First-time setup |
| `make up` | Start all services |
| `make down` | Stop (keep data) |
| `make test` | Run pytest suite |
| `make logs` | Follow scheduler logs |
| `make status` | Container status |
| `make clean` | Destroy everything |
