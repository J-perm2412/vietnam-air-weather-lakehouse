.PHONY: up build down ps logs airflow-logs lint test ingest process dbt-build dbt-docs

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

test:
	pytest -v

ingest:
	python -m ingestion.load_bronze

process:
	python -m processing.bronze_to_silver

dbt-build:
	dbt build --project-dir dbt_project --profiles-dir dbt_project

dbt-docs:
	dbt docs generate --project-dir dbt_project --profiles-dir dbt_project
