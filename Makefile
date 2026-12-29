.PHONY: help up down build logs migrate test lint typecheck

help:
	@echo "Available targets:"
	@echo "  make up        - Build and start Phase 1 Docker Compose stack"
	@echo "  make down      - Stop and remove containers"
	@echo "  make logs      - Tail container logs"
	@echo "  make migrate   - Run Alembic migrations to head"
	@echo "  make test      - Run pytest suite"
	@echo "  make lint      - Run ruff linter and format check"
	@echo "  make typecheck - Run mypy strict type checks"

up:
	docker compose up --build -d

down:
	docker compose down

logs:
	docker compose logs -f

migrate:
	alembic upgrade head

test:
	pytest -v

lint:
	ruff check src tests && ruff format --check src tests

typecheck:
	mypy src
