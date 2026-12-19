PY ?= .venv/bin/python

.PHONY: install format lint typecheck test check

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

check: lint typecheck test
