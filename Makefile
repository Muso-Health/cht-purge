PY ?= .venv/bin/python

PG_CONTAINER ?= cht-purge-test-pg
PG_PORT ?= 55432
# The oldest PostgreSQL the tool supports, as on Cloud SQL instances still on 14.
PG_IMAGE ?= postgres:14
TEST_DATABASE_URL ?= postgresql://postgres:test@127.0.0.1:$(PG_PORT)/cht_purge_test
GCS_CONTAINER ?= cht-purge-test-gcs
GCS_PORT ?= 54443
TEST_GCS_URL ?= http://127.0.0.1:$(GCS_PORT)

.PHONY: install format lint typecheck test test-pg pg-up pg-down gcs-up gcs-down test-all check \
	lock image \
	grafana-dashboard grafana-preview grafana-preview-down

install:
	$(PY) -m pip install -e '.[dev]'

format:
	$(PY) -m ruff format src tests tools
	$(PY) -m ruff check --fix src tests tools

lint:
	$(PY) -m ruff format --check src tests tools
	$(PY) -m ruff check src tests tools
	.venv/bin/shellcheck release.sh import-bigquery.sh deploy/grafana/preview/preview.sh

typecheck:
	$(PY) -m mypy

test:
	$(PY) -m pytest -q

# A throwaway local PostgreSQL for the adapter tests (needs Docker); data lives in memory only.
pg-up:
	docker run -d --rm --name $(PG_CONTAINER) -e POSTGRES_PASSWORD=test \
		-e POSTGRES_DB=cht_purge_test -p 127.0.0.1:$(PG_PORT):5432 --tmpfs /var/lib/postgresql/data \
		$(PG_IMAGE)

pg-down:
	docker stop $(PG_CONTAINER)

test-pg:
	CHT_PURGE_TEST_DATABASE_URL=$(TEST_DATABASE_URL) CHT_PURGE_REQUIRE_POSTGRESQL=1 $(PY) -m pytest -q

# A throwaway local Cloud Storage emulator for the Cloud Storage adapter tests (needs Docker).
gcs-up:
	docker run -d --rm --name $(GCS_CONTAINER) -p 127.0.0.1:$(GCS_PORT):4443 \
		fsouza/fake-gcs-server:1.52 -scheme http -port 4443 -public-host 127.0.0.1:$(GCS_PORT)

gcs-down:
	docker stop $(GCS_CONTAINER)

# Every test, none skipped: needs pg-up and gcs-up.
test-all:
	CHT_PURGE_TEST_DATABASE_URL=$(TEST_DATABASE_URL) CHT_PURGE_REQUIRE_POSTGRESQL=1 \
		CHT_PURGE_TEST_GCS_URL=$(TEST_GCS_URL) CHT_PURGE_REQUIRE_GCS=1 $(PY) -m pytest -q

check: lint typecheck test

# Regenerate deploy/grafana/dashboards/cht-purge.json from tools/grafana_dashboard.py.
grafana-dashboard:
	$(PY) -m tools.grafana_dashboard

# Local look at the Grafana dashboard with synthetic data (needs Docker). Never for production.
grafana-preview:
	deploy/grafana/preview/preview.sh up

grafana-preview-down:
	deploy/grafana/preview/preview.sh down

# Regenerate the hash-locked requirements the container image installs.
lock:
	.venv/bin/pip-compile -q --generate-hashes --strip-extras --allow-unsafe --no-emit-index-url \
		--extra postgresql --extra gcs -o requirements/runtime.txt pyproject.toml
	.venv/bin/pip-compile -q --generate-hashes --strip-extras --allow-unsafe --no-emit-index-url \
		-o requirements/build.txt requirements/build.in

# Build the image locally (release.sh builds it on Cloud Build instead).
image:
	docker build --tag cht-purge:local .
