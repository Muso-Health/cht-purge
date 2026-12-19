import psycopg
import pytest

from cht_purge.adapters.postgresql import (
    RecordKeepingError,
    available_migrations,
    check_schema,
    connect,
    migrate,
)


def test_migrations_are_numbered_from_one_without_gaps() -> None:
    versions = [m.version for m in available_migrations()]
    assert versions == list(range(1, len(versions) + 1))


def test_migrate_applies_everything_once(database_url: str, schema: str) -> None:
    with connect(database_url, schema) as connection:
        with pytest.raises(RecordKeepingError, match="migrate"):
            check_schema(connection, schema)
        applied = migrate(connection, schema)
        assert [m.version for m in applied] == [m.version for m in available_migrations()]
        assert migrate(connection, schema) == ()
        check_schema(connection, schema)
        rows = connection.execute("SELECT version, name FROM schema_migration").fetchall()
        assert rows[0] == (1, "candidates_and_runs")


def test_a_changed_migration_is_refused(connection: psycopg.Connection, schema: str) -> None:
    connection.execute("UPDATE schema_migration SET checksum = 'other' WHERE version = 1")
    with pytest.raises(RecordKeepingError, match="changed"):
        check_schema(connection, schema)
    with pytest.raises(RecordKeepingError, match="changed"):
        migrate(connection, schema)


def test_a_newer_schema_is_refused(connection: psycopg.Connection, schema: str) -> None:
    connection.execute(
        "INSERT INTO schema_migration (version, name, checksum) VALUES (999, 'future', 'x')"
    )
    with pytest.raises(RecordKeepingError, match="newer"):
        check_schema(connection, schema)


def test_connection_errors_are_reported_without_the_dsn() -> None:
    secret_url = "postgresql://user:s3cret@127.0.0.1:1/none?connect_timeout=1"
    with pytest.raises(RecordKeepingError) as raised:
        connect(secret_url, "x")
    assert "s3cret" not in str(raised.value)
