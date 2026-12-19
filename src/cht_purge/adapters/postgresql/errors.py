from __future__ import annotations

from collections.abc import Callable
from functools import wraps

import psycopg

from cht_purge.adapters.record_keeping import RecordKeepingError
from cht_purge.application.ports import AuditLogUnavailableError, UnexpectedResponseError

__all__ = [
    "DatabaseUnavailableError",
    "LockLostError",
    "RecordKeepingError",
    "describe",
    "record_keeping",
    "unexpected",
]


class DatabaseUnavailableError(RecordKeepingError, AuditLogUnavailableError):
    """The database stayed unreachable after every reconnection attempt."""


class LockLostError(RecordKeepingError, AuditLogUnavailableError):
    """A reconnected session could not take back the run lock: another run may hold it."""


def describe(error: psycopg.Error) -> str:
    """The server's message only: never the connection string."""
    diagnostic = getattr(error, "diag", None)
    primary = diagnostic.message_primary if diagnostic is not None else None
    return f"postgresql: {primary or type(error).__name__}"


def unexpected[**P, T](function: Callable[P, T]) -> Callable[P, T]:
    @wraps(function)
    def wrapper(*args: P.args, **kwargs: P.kwargs) -> T:
        try:
            return function(*args, **kwargs)
        except psycopg.Error as error:
            raise UnexpectedResponseError(describe(error)) from error
        except RecordKeepingError as error:
            raise UnexpectedResponseError(f"postgresql: {error}") from error

    return wrapper


def record_keeping[**P, T](function: Callable[P, T]) -> Callable[P, T]:
    @wraps(function)
    def wrapper(*args: P.args, **kwargs: P.kwargs) -> T:
        try:
            return function(*args, **kwargs)
        except psycopg.Error as error:
            raise RecordKeepingError(describe(error)) from error

    return wrapper
