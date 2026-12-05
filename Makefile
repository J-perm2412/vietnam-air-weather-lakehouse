.PHONY: up build down ps logs airflow-logs lint sql-lint test ingest ingest-forecast process process-forecast dbt-build dbt-docs dashboard

up:
	docker compose up -d

build:
	docker compose up -d --build

down:
	docker compose down

ps:
	docker compose ps

logs:
	docker compose logs -f

airflow-logs:
	docker compose logs -f airflow-webserver airflow-scheduler

lint:
	ruff check .

sql-lint:
	sqlfluff lint dbt_project/models dbt_project/tests

test:
	pytest -v

ingest:
	python -m ingestion.load_bronze

ingest-forecast:
	python -m ingestion.load_forecast

process:
	python -m processing.bronze_to_silver

process-forecast:
	python -m processing.forecast_to_silver

dbt-build:
	dbt build --project-dir dbt_project --profiles-dir dbt_project

dbt-docs:
	dbt docs generate --project-dir dbt_project --profiles-dir dbt_project

dashboard:
	streamlit run dashboard/app.py
