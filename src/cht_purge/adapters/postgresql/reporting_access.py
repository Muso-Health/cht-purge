"""Give a dashboard role read access to the reporting views, and to nothing else."""

from __future__ import annotations

from dataclasses import dataclass

import psycopg
from psycopg import errors, sql

from .errors import RecordKeepingError, record_keeping

REPORTING_VIEW_PREFIX = "report_"


@dataclass(frozen=True)
class ReportingGrant:
    role: str
    views: tuple[str, ...]
    search_path_set: bool
    search_path_statement: str


@record_keeping
def grant_reporting(connection: psycopg.Connection, schema: str, role: str) -> ReportingGrant:
    """Views run with their owner's rights, so the role needs no grant on any table."""
    found = connection.execute(
        "SELECT rolsuper OR rolbypassrls, rolname = current_user FROM pg_roles WHERE rolname = %s",
        (role,),
    ).fetchone()
    if found is None:
        raise RecordKeepingError(
            f"role {role} does not exist: create it first (CREATE ROLE {role} LOGIN, then"
            " set its password with \\password in psql)"
        )
    privileged, is_self = found
    if privileged or is_self:
        raise RecordKeepingError(
            f"role {role} is a superuser or the role running this command; a dashboard needs"
            " a role of its own"
        )
    role_name = sql.Identifier(role)
    schema_name = sql.Identifier(schema)
    with connection.transaction():
        views = tuple(
            name
            for (name,) in connection.execute(
                "SELECT table_name FROM information_schema.views"
                " WHERE table_schema = %s AND starts_with(table_name, %s) ORDER BY table_name",
                (schema, REPORTING_VIEW_PREFIX),
            ).fetchall()
        )
        connection.execute(
            sql.SQL("REVOKE ALL ON ALL TABLES IN SCHEMA {} FROM {}").format(schema_name, role_name)
        )
        connection.execute(
            sql.SQL("REVOKE CREATE ON SCHEMA {} FROM {}").format(schema_name, role_name)
        )
        connection.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(schema_name, role_name))
        for view in views:
            connection.execute(
                sql.SQL("GRANT SELECT ON {}.{} TO {}").format(
                    schema_name, sql.Identifier(view), role_name
                )
            )
        _verify_read_only(connection, schema, role)
    search_path = sql.SQL("ALTER ROLE {} SET search_path TO {}").format(role_name, schema_name)
    statement = search_path.as_string(connection)
    try:
        with connection.transaction():
            connection.execute(search_path)
    except errors.InsufficientPrivilege:
        return ReportingGrant(role, views, False, statement)
    return ReportingGrant(role, views, True, statement)


def _verify_read_only(connection: psycopg.Connection, schema: str, role: str) -> None:
    """Rights inherited from other roles or granted to PUBLIC survive the revokes above."""
    exposed = connection.execute(
        "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace"
        " WHERE n.nspname = %(schema)s AND (c.relkind IN ('r', 'p')"
        "   OR (c.relkind = 'v' AND NOT starts_with(c.relname, %(prefix)s)))"
        " AND has_table_privilege(%(role)s, c.oid, 'SELECT, INSERT, UPDATE, DELETE, TRUNCATE')"
        " ORDER BY c.relname",
        {"schema": schema, "role": role, "prefix": REPORTING_VIEW_PREFIX},
    ).fetchall()
    writable = connection.execute(
        "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace"
        " WHERE n.nspname = %(schema)s AND starts_with(c.relname, %(prefix)s)"
        " AND has_table_privilege(%(role)s, c.oid, 'INSERT, UPDATE, DELETE, TRUNCATE')",
        {"schema": schema, "role": role, "prefix": REPORTING_VIEW_PREFIX},
    ).fetchall()
    creatable = connection.execute(
        "SELECT nspname FROM pg_namespace"
        " WHERE nspname <> 'information_schema' AND NOT starts_with(nspname, 'pg_')"
        " AND has_schema_privilege(%s, oid, 'CREATE') ORDER BY nspname",
        (role,),
    ).fetchall()
    names = [name for (name,) in [*exposed, *writable]]
    names += [f"schema {name}" for (name,) in creatable]
    if names:
        hint = "on Cloud SQL: REVOKE cloudsqlsuperuser FROM the role"
        if ("public",) in creatable:
            hint += "; PostgreSQL 14 and older: REVOKE CREATE ON SCHEMA public FROM PUBLIC"
        raise RecordKeepingError(
            f"role {role} could still read or change {', '.join(names)}, through PUBLIC or a"
            f" role it belongs to ({hint}); nothing was granted"
        )
