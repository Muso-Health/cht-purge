#!/usr/bin/env bash
# Local preview of the CHT purge dashboard with synthetic data. Never use in production.
#   deploy/grafana/preview/preview.sh up     start, fill with 28 days of history, open on :3000
#   deploy/grafana/preview/preview.sh down   stop and discard everything
# Environment: PREVIEW_GRAFANA_PORT (3000), PREVIEW_POSTGRES_PORT (55434),
# PREVIEW_GRAFANA_IMAGE (the minimum supported Grafana), PYTHON (.venv/bin/python).
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"
PYTHON="${PYTHON:-$ROOT/.venv/bin/python}"
COMPOSE=(docker compose --file "$HERE/compose.yaml")
GRAFANA_PORT="${PREVIEW_GRAFANA_PORT:-3000}"
POSTGRES_PORT="${PREVIEW_POSTGRES_PORT:-55434}"

die() {
    echo "preview: $*" >&2
    exit 1
}

random_password() {
    "$PYTHON" -c 'import secrets; print(secrets.token_urlsafe(24))'
}

up() {
    command -v docker >/dev/null || die "docker is required"
    [ -x "$PYTHON" ] || die "no Python at $PYTHON; run make install, or set PYTHON"
    "$PYTHON" -c 'import psycopg' 2>/dev/null || die "psycopg missing; run make install"
    PREVIEW_ADMIN_PASSWORD="$(random_password)"
    PREVIEW_READER_PASSWORD="$(random_password)"
    export PREVIEW_ADMIN_PASSWORD PREVIEW_READER_PASSWORD
    "${COMPOSE[@]}" up --detach --wait postgres
    local dsn="postgresql://postgres:${PREVIEW_ADMIN_PASSWORD}@127.0.0.1:${POSTGRES_PORT}/cht_purge"
    echo "preview: writing synthetic history (about a minute)"
    PREVIEW_DSN="$dsn" "$PYTHON" - <<'PY'
import os
from datetime import UTC, datetime

from psycopg import sql

from cht_purge.adapters.postgresql import Database, grant_reporting
from cht_purge.adapters.postgresql.demo import load_demo

with Database(os.environ["PREVIEW_DSN"], "cht_purge") as database:
    summary = load_demo(database, datetime.now(UTC))
    database.connection.execute(
        sql.SQL("CREATE ROLE purge_dashboard LOGIN PASSWORD {}").format(
            sql.Literal(os.environ["PREVIEW_READER_PASSWORD"])
        )
    )
    database.run(lambda c: grant_reporting(c, "cht_purge", "purge_dashboard"))
print(f"preview: {summary.runs} runs, {summary.batches} batches, {summary.purged} purged")
PY
    "${COMPOSE[@]}" up --detach --wait grafana
    echo "preview: open http://127.0.0.1:${GRAFANA_PORT}/d/cht-purge-progress"
    echo "preview: stop with: $0 down"
}

down() {
    "${COMPOSE[@]}" down --volumes --remove-orphans
}

case "${1:-}" in
    up) up ;;
    down) down ;;
    *) die "usage: $0 up|down" ;;
esac
