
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

ALEMBIC := .venv/bin/alembic

.PHONY: db-upgrade db-current db-history db-sql

db-upgrade:
	POSTGRES_HOST=localhost $(ALEMBIC) upgrade head

db-current:
	POSTGRES_HOST=localhost $(ALEMBIC) current

db-history:
	$(ALEMBIC) history

db-sql:
	POSTGRES_HOST=localhost $(ALEMBIC) upgrade head --sql

.PHONY: db-test-upgrade test-postgres coverage-postgres

db-test-upgrade:
	POSTGRES_HOST=localhost \
	POSTGRES_DB=industriascope_test \
	$(ALEMBIC) upgrade head

test-postgres:
	RUN_POSTGRES_INTEGRATION=1 $(PYTHON) -m pytest \
		-o addopts="" \
		tests/integration/test_ingestion_repository.py -v

coverage-postgres:
	RUN_POSTGRES_INTEGRATION=1 $(PYTHON) -m pytest \
		-o addopts="" \
		tests/unit \
		tests/integration/test_ingestion_repository.py \
		--cov=services \
		--cov=shared \
		--cov-report=term-missing

.PHONY: test-recovery test-retry coverage-integration

test-recovery:
	RUN_RECOVERY_INTEGRATION=1 $(PYTHON) -m pytest \
		-o addopts="" \
		tests/integration/test_ingestion_recovery.py \
		-v

test-retry:
	RUN_RETRY_INTEGRATION=1 $(PYTHON) -m pytest \
		-o addopts="" \
		tests/integration/test_ingestion_retry.py \
		-v

coverage-integration:
	RUN_POSTGRES_INTEGRATION=1 \
	RUN_RECOVERY_INTEGRATION=1 \
	RUN_RETRY_INTEGRATION=1 \
	$(PYTHON) -m pytest \
		-o addopts="" \
		tests/unit \
		tests/integration/test_ingestion_repository.py \
		tests/integration/test_ingestion_recovery.py \
		tests/integration/test_ingestion_retry.py \
		--cov=services \
		--cov=shared \
		--cov-report=term-missing