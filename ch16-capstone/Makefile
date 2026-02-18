.PHONY: up down restart logs test clean init status

up:
	docker compose up -d
	@echo "🚀 StockPulse is running!"
	@echo "   Airflow UI:  http://localhost:8080  (admin / admin)"
	@echo "   Dashboard:   http://localhost:8501"

down:
	docker compose down

restart:
	docker compose restart airflow-scheduler airflow-webserver

init:
	docker compose up -d postgres
	sleep 5
	docker compose up airflow-init
	@echo "✅ Airflow initialized. Run 'make up' to start."

logs:
	docker compose logs -f airflow-scheduler

test:
	docker compose exec airflow-scheduler python -m pytest tests/ -v

status:
	docker compose ps

clean:
	docker compose down -v
	rm -rf data/raw/*.json
	@echo "🧹 Everything cleaned. Run 'make init' to start fresh."
