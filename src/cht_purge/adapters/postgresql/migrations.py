"""Versioned schema migrations, applied in order inside one transaction."""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from importlib import resources

import psycopg
from psycopg import sql

from .errors import RecordKeepingError, record_keeping

_FILE = re.compile(r"^(\d{4})_([a-z0-9_]+)\.sql$")


@dataclass(frozen=True)
class Migration:
    version: int
    name: str
    sql: str

    @property
    def checksum(self) -> str:
        return hashlib.sha256(self.sql.encode()).hexdigest()


def available_migrations() -> tuple[Migration, ...]:
    found = []
    for entry in resources.files(__package__).joinpath("migrations").iterdir():
        match = _FILE.match(entry.name)
        if match:
            found.append(Migration(int(match[1]), match[2], entry.read_text(encoding="utf-8")))
    return tuple(sorted(found, key=lambda m: m.version))


def _applied(connection: psycopg.Connection, schema: str) -> dict[int, str]:
    exists = connection.execute(
        "SELECT to_regclass(%s) IS NOT NULL", (f"{schema}.schema_migration",)
    ).fetchone()
    if not exists or not exists[0]:
        return {}
    rows = connection.execute("SELECT version, checksum FROM schema_migration").fetchall()
    return {int(version): str(checksum) for version, checksum in rows}


def _verify(applied: dict[int, str], schema: str) -> list[Migration]:
    known = {m.version: m for m in available_migrations()}
    newer = sorted(set(applied) - set(known))
    if newer:
        raise RecordKeepingError(
            f"schema {schema} has migration(s) {newer} newer than this version of the tool"
        )
    for version, checksum in applied.items():
        if known[version].checksum != checksum:
            raise RecordKeepingError(
                f"migration {version} changed after it was applied to schema {schema}"
            )
    return [m for v, m in sorted(known.items()) if v not in applied]


@record_keeping
def check_schema(connection: psycopg.Connection, schema: str) -> None:
    pending = _verify(_applied(connection, schema), schema)
    if pending:
        raise RecordKeepingError(
            f"schema {schema} lacks {len(pending)} migration(s); run the migrate command"
        )


@record_keeping
def migrate(connection: psycopg.Connection, schema: str) -> tuple[Migration, ...]:
    with connection.transaction():
        connection.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
            (f"cht_purge:migrate:{schema}",),
        )
        connection.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
        connection.execute(
            "CREATE TABLE IF NOT EXISTS schema_migration ("
            " version integer PRIMARY KEY, name text NOT NULL, checksum text NOT NULL,"
            " applied_at timestamptz NOT NULL DEFAULT now())"
        )
        pending = _verify(_applied(connection, schema), schema)
        for migration in pending:
            connection.execute(migration.sql.encode())
            connection.execute(
                "INSERT INTO schema_migration (version, name, checksum) VALUES (%s, %s, %s)",
                (migration.version, migration.name, migration.checksum),
            )
    return tuple(pending)
