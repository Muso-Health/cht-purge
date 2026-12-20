"""A dashboard role reads the reporting views and nothing else."""

from collections.abc import Iterator
from typing import Any

import psycopg
import pytest
from psycopg import errors
from psycopg.conninfo import make_conninfo

from cht_purge.adapters.postgresql import Database, RecordKeepingError, grant_reporting
from tests.adapters.postgresql.test_reporting_views import REPORTING_VIEWS


@pytest.fixture
def reader(
    database: Database, database_url: str, role: tuple[str, str]
) -> Iterator[psycopg.Connection[Any]]:
    name, password = role
    database.connection.execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
    database.run(lambda connection: grant_reporting(connection, database.schema, name))
    with psycopg.connect(
        make_conninfo(database_url, user=name, password=password), autocommit=True
    ) as connection:
        yield connection


def denied(connection: psycopg.Connection[Any], statement: str) -> bool:
    try:
        connection.execute(statement.encode())
    except errors.InsufficientPrivilege:
        return True
    return False


def test_the_role_reads_every_reporting_view_without_naming_the_schema(
    reader: psycopg.Connection[Any],
) -> None:
    for view in REPORTING_VIEWS:
        reader.execute(f"SELECT * FROM {view} LIMIT 1".encode()).fetchall()


def test_the_role_cannot_read_the_tables(reader: psycopg.Connection[Any]) -> None:
    for table in ("candidate", "outcome", "candidate_import", "batch", "run", "target"):
        assert denied(reader, f"SELECT 1 FROM {table} LIMIT 1"), table
    assert denied(reader, "SELECT 1 FROM progress LIMIT 1")


def test_the_role_cannot_write_anywhere(
    reader: psycopg.Connection[Any], database: Database
) -> None:
    assert denied(reader, "INSERT INTO candidate_list (name) VALUES ('x')")
    assert denied(reader, "UPDATE target SET purged_total = 0")
    assert denied(reader, "DELETE FROM run")
    assert denied(reader, "TRUNCATE batch")
    assert denied(reader, "DELETE FROM report_runs")
    assert denied(reader, "CREATE TABLE intruder (x int)")
    assert denied(reader, "CREATE TABLE public.intruder (x int)")
    assert denied(reader, f"CREATE VIEW {database.schema}.intruder AS SELECT 1")


def test_granting_is_repeatable_and_lists_the_views(
    database: Database, role: tuple[str, str]
) -> None:
    name, _ = role
    first = database.run(lambda connection: grant_reporting(connection, database.schema, name))
    again = database.run(lambda connection: grant_reporting(connection, database.schema, name))
    assert first.views == again.views == tuple(sorted(REPORTING_VIEWS))
    assert first.search_path_set


def test_an_unknown_role_is_refused(database: Database) -> None:
    with pytest.raises(RecordKeepingError, match="does not exist"):
        database.run(lambda connection: grant_reporting(connection, database.schema, "nobody_x"))


def test_a_superuser_is_refused(database: Database, database_url: str) -> None:
    with psycopg.connect(database_url) as admin:
        (user,) = admin.execute("SELECT current_user").fetchone() or ("",)
    with pytest.raises(RecordKeepingError, match="superuser"):
        database.run(lambda connection: grant_reporting(connection, database.schema, user))


def test_a_role_that_could_still_read_a_table_is_refused(
    database: Database, role: tuple[str, str]
) -> None:
    database.connection.execute("GRANT SELECT ON candidate TO PUBLIC")
    with pytest.raises(RecordKeepingError, match="could still read or change candidate"):
        database.run(lambda connection: grant_reporting(connection, database.schema, role[0]))


def test_a_role_that_could_create_tables_in_another_schema_is_refused(
    database: Database, role: tuple[str, str]
) -> None:
    """PostgreSQL 14 and older let PUBLIC create tables in the public schema by default."""
    database.connection.execute("GRANT CREATE ON SCHEMA public TO PUBLIC")
    try:
        with pytest.raises(RecordKeepingError) as raised:
            database.run(lambda connection: grant_reporting(connection, database.schema, role[0]))
    finally:
        database.connection.execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
    assert "schema public" in str(raised.value)
    assert "REVOKE CREATE ON SCHEMA public FROM PUBLIC" in str(raised.value)


def test_a_role_inheriting_from_the_owner_is_refused(
    database: Database, role: tuple[str, str]
) -> None:
    owner = database.connection.execute(
        "SELECT nspowner::regrole::text FROM pg_namespace WHERE nspname = %s",
        (database.schema,),
    ).fetchone()
    assert owner is not None
    database.connection.execute(f'GRANT "{owner[0]}" TO "{role[0]}"'.encode())
    with pytest.raises(RecordKeepingError, match="could still"):
        database.run(lambda connection: grant_reporting(connection, database.schema, role[0]))
