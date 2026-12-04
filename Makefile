.PHONY: up down ps logs lint test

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
