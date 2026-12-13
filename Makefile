
PYTHON := .venv/bin/python
RUFF := .venv/bin/ruff

.PHONY: install run test coverage lint format check

install:
	$(PYTHON) -m pip install -r services/api/requirements.txt
	$(PYTHON) -m pip install -r requirements-dev.txt
	$(PYTHON) -m pip install -r services/ingestion/requirements.txt

run:
	$(PYTHON) -m uvicorn services.api.app.main:app --host 127.0.0.1 --port 8000 --reload

test:
	$(PYTHON) -m pytest

coverage:
	$(PYTHON) -m pytest \
		--cov=services \
		--cov=shared \
		--cov=services.api \
		--cov-report=term-missing

lint:
	$(RUFF) check .

format:
	$(RUFF) format .

check:
	$(RUFF) check .
	$(RUFF) format --check .
	$(PYTHON) -m pytest


.PHONY: docker-build up down logs ps stats restart

docker-build:
	docker compose build

up:
	docker compose up -d --build

down:
	docker compose down

logs:
	docker compose logs -f

ps:
	docker compose ps

stats:
	docker stats --no-stream

restart:
	docker compose restart

.PHONY: ingest

ingest:
	$(PYTHON) -m services.ingestion.main