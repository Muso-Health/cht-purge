PY ?= .venv/bin/python

PG_CONTAINER ?= cht-purge-test-pg
PG_PORT ?= 55432
TEST_DATABASE_URL ?= postgresql://postgres:test@127.0.0.1:$(PG_PORT)/cht_purge_test

.PHONY: install format lint typecheck test test-pg pg-up pg-down check

install:
	$(PY) -m pip install -e '.[dev]'

format:
	$(PY) -m ruff format src tests
	$(PY) -m ruff check --fix src tests

lint:
	$(PY) -m ruff format --check src tests
	$(PY) -m ruff check src tests

typecheck:
	$(PY) -m mypy

test:
	$(PY) -m pytest -q

# A throwaway local PostgreSQL for the adapter tests (needs Docker); data lives in memory only.
pg-up:
	docker run -d --rm --name $(PG_CONTAINER) -e POSTGRES_PASSWORD=test \
		-e POSTGRES_DB=cht_purge_test -p 127.0.0.1:$(PG_PORT):5432 --tmpfs /var/lib/postgresql/data \
		postgres:16-alpine

pg-down:
	docker stop $(PG_CONTAINER)

test-pg:
	CHT_PURGE_TEST_DATABASE_URL=$(TEST_DATABASE_URL) CHT_PURGE_REQUIRE_POSTGRESQL=1 $(PY) -m pytest -q

check: lint typecheck test
