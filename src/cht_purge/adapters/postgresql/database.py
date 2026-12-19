"""One database session that survives dropped connections."""

from __future__ import annotations

import time
from collections.abc import Callable

import psycopg

from .connection import Connection, connect
from .errors import DatabaseUnavailableError, LockLostError, RecordKeepingError

DEFAULT_ATTEMPTS = 5
DEFAULT_DELAY_SECONDS = 2.0


class _UnreachableError(Exception):
    pass


class Database:
    """Runs units of work on one session, reconnecting a bounded number of times.

    A unit of work must be safe to run again: it may be retried after a connection broke at any
    point, including during its commit. Session locks held when the connection broke are taken
    again on the new session; if one cannot be, the hold is lost and nothing is retried.
    """

    def __init__(
        self,
        dsn: str,
        schema: str,
        *,
        attempts: int = DEFAULT_ATTEMPTS,
        delay_seconds: float = DEFAULT_DELAY_SECONDS,
        sleep: Callable[[float], None] = time.sleep,
        password: str | None = None,
    ) -> None:
        if attempts < 0 or delay_seconds < 0:
            raise ValueError("reconnection attempts and delay must not be negative")
        self._dsn = dsn
        self._password = password
        self.schema = schema
        self._attempts = attempts
        self._delay = delay_seconds
        self._sleep = sleep
        self._locks: set[str] = set()
        self._connection: Connection | None = connect(dsn, schema, password)
        self.reconnections = 0

    @property
    def connection(self) -> Connection:
        if self._connection is None or self._connection.broken or self._connection.closed:
            self.run(lambda _: None)
        assert self._connection is not None
        return self._connection

    def run[T](self, work: Callable[[Connection], T]) -> T:
        failures = 0
        while True:
            try:
                if self._connection is None or self._connection.broken or self._connection.closed:
                    self._reopen()
                assert self._connection is not None
                return work(self._connection)
            except (psycopg.OperationalError, _UnreachableError) as error:
                alive = self._connection is not None and not self._connection.broken
                if isinstance(error, psycopg.OperationalError) and alive:
                    raise
                failures += 1
                if failures > self._attempts:
                    raise DatabaseUnavailableError(
                        f"database unreachable after {self._attempts} reconnection attempt(s)"
                    ) from None
                self._sleep(self._delay * 2 ** (failures - 1))

    def _reopen(self) -> None:
        if self._connection is not None:
            self._connection.close()
        self._connection = None
        try:
            opened = connect(self._dsn, self.schema, self._password)
        except RecordKeepingError as error:
            raise _UnreachableError from error
        for key in sorted(self._locks):
            if not _take(opened, key):
                opened.close()
                self._locks.clear()
                raise LockLostError(f"the run lock {key!r} was taken by another session")
        self._connection = opened
        self.reconnections += 1

    def try_lock(self, key: str) -> bool:
        taken = self.run(lambda connection: _take(connection, key))
        if taken:
            self._locks.add(key)
        return taken

    def unlock(self, key: str) -> None:
        if key not in self._locks:
            return
        self._locks.discard(key)
        if self._connection is not None and not self._connection.broken:
            self._connection.execute("SELECT pg_advisory_unlock(hashtextextended(%s, 0))", (key,))

    def close(self) -> None:
        if self._connection is not None:
            self._connection.close()

    def __enter__(self) -> Database:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


def _take(connection: Connection, key: str) -> bool:
    row = connection.execute(
        "SELECT pg_try_advisory_lock(hashtextextended(%s, 0))", (key,)
    ).fetchone()
    return bool(row and row[0])
