"""Fixtures for tests that need a real, disposable PostgreSQL database.

Set CHT_PURGE_TEST_DATABASE_URL (for example postgresql://postgres:test@127.0.0.1:55432/postgres)
to run them; every test works in a schema of its own, dropped afterwards. With
CHT_PURGE_REQUIRE_POSTGRESQL set, as in CI, a missing database fails instead of skipping.
"""

import os
import uuid
from collections.abc import Iterator
from typing import Any

import pytest

DATABASE_URL_ENV = "CHT_PURGE_TEST_DATABASE_URL"
REQUIRED_ENV = "CHT_PURGE_REQUIRE_POSTGRESQL"

try:
    import psycopg
    from psycopg import sql

    from cht_purge.adapters.postgresql import Database, migrate

    HAVE_PSYCOPG = True
except ImportError:  # pragma: no cover - the postgresql extra is not installed
    HAVE_PSYCOPG = False


def _unavailable(reason: str) -> None:
    if os.environ.get(REQUIRED_ENV):
        pytest.fail(f"{REQUIRED_ENV} is set but {reason}")
    pytest.skip(f"PostgreSQL tests skipped: {reason}")


@pytest.fixture
def database_url() -> str:
    if not HAVE_PSYCOPG:
        _unavailable("psycopg is not installed (pip install -e '.[dev]')")
    url = os.environ.get(DATABASE_URL_ENV, "")
    if not url:
        _unavailable(f"set {DATABASE_URL_ENV} to a disposable database")
    return url


@pytest.fixture
def schema(database_url: str) -> Iterator[str]:
    name = f"test_{uuid.uuid4().hex[:12]}"
    yield name
    with psycopg.connect(database_url, autocommit=True) as connection:
        connection.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(name)))


@pytest.fixture
def database(database_url: str, schema: str) -> Iterator[Any]:
    with Database(database_url, schema, attempts=3, delay_seconds=0.05) as opened:
        opened.run(lambda connection: migrate(connection, schema))
        yield opened


@pytest.fixture
def connection(database: Any) -> Any:
    return database.connection
