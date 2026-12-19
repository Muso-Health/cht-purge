from __future__ import annotations

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from .errors import RecordKeepingError, describe

type Connection = psycopg.Connection


def _scrubbed(message: str, dsn: str) -> str:
    try:
        password = conninfo_to_dict(dsn).get("password")
    except psycopg.Error:
        return "invalid connection string"
    first_line = message.strip().splitlines()[0] if message.strip() else "connection failed"
    return first_line.replace(str(password), "***") if password else first_line


def connect(dsn: str, schema: str, password: str | None = None) -> Connection:
    """An autocommit connection whose unqualified names resolve in ``schema``."""
    try:
        conninfo = make_conninfo(dsn, password=password) if password else dsn
        connection = psycopg.connect(conninfo, autocommit=True, application_name="cht-purge")
    except psycopg.Error as error:
        message = _scrubbed(str(error), dsn)
        if password:
            message = message.replace(password, "***")
        raise RecordKeepingError(f"cannot connect: {message}") from None
    try:
        connection.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
    except psycopg.Error as error:
        connection.close()
        raise RecordKeepingError(describe(error)) from error
    return connection
