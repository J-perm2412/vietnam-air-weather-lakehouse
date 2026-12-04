.PHONY: up down ps logs lint test ingest

up:
	docker compose up -d

down:
	docker compose down

ps:
	docker compose ps

logs:
	docker compose logs -f

lint:
	ruff check .

test:
	pytest -v

ingest:
	python -m ingestion.load_bronze
