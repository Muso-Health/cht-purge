"""PostgreSQL adapter tests run against a real, disposable database.

Set CHT_PURGE_TEST_DATABASE_URL (for example postgresql://postgres:test@127.0.0.1:55432/postgres)
to run them; every test works in a schema of its own, dropped afterwards. With
CHT_PURGE_REQUIRE_POSTGRESQL set, as in CI, a missing database fails instead of skipping.
"""

import os
import uuid
from collections.abc import Iterator

import pytest

DATABASE_URL_ENV = "CHT_PURGE_TEST_DATABASE_URL"
REQUIRED_ENV = "CHT_PURGE_REQUIRE_POSTGRESQL"

try:
    import psycopg
    from psycopg import sql

    from cht_purge.adapters.postgresql import connect, migrate
except ImportError:  # pragma: no cover - the postgresql extra is not installed
    collect_ignore_glob = ["test_*.py"]


@pytest.fixture
def database_url() -> str:
    url = os.environ.get(DATABASE_URL_ENV)
    if not url:
        if os.environ.get(REQUIRED_ENV):
            pytest.fail(f"{REQUIRED_ENV} is set but {DATABASE_URL_ENV} is not")
        pytest.skip(f"PostgreSQL tests skipped: set {DATABASE_URL_ENV} to a disposable database")
    return url


@pytest.fixture
def schema(database_url: str) -> Iterator[str]:
    name = f"test_{uuid.uuid4().hex[:12]}"
    yield name
    with psycopg.connect(database_url, autocommit=True) as connection:
        connection.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(name)))


@pytest.fixture
def connection(database_url: str, schema: str) -> Iterator[psycopg.Connection]:
    with connect(database_url, schema) as opened:
        migrate(opened, schema)
        yield opened
