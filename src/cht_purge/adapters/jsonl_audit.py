"""Append-only audit log: one JSON object per line, fsynced after every batch."""

from __future__ import annotations

import fcntl
import json
import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from cht_purge.application.ports import AuditLogBusyError
from cht_purge.domain.audit import BatchRecord

from .audit_codec import decode, encode

PRIVATE_FILE = 0o600
PRIVATE_DIRECTORY = 0o700


class AuditLogError(Exception):
    """The audit log cannot be read; it must be inspected before any further run."""


class JsonlAuditLog:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock_path = path.with_name(path.name + ".lock")

    def records(self) -> tuple[BatchRecord, ...]:
        if not self.path.exists():
            return ()
        records: list[BatchRecord] = []
        with self.path.open(encoding="utf-8") as handle:
            for number, line in enumerate(handle, start=1):
                if not line.strip():
                    continue
                try:
                    records.append(decode(json.loads(line)))
                except (ValueError, KeyError, TypeError) as error:
                    raise AuditLogError(f"{self.path}: line {number}: {error}") from error
        return tuple(records)

    def append(self, record: BatchRecord) -> None:
        self._prepare_directory()
        line = json.dumps(encode(record), ensure_ascii=False, separators=(",", ":")) + "\n"
        descriptor = os.open(self.path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, PRIVATE_FILE)
        try:
            os.write(descriptor, line.encode("utf-8"))
            os.fsync(descriptor)
        finally:
            os.close(descriptor)

    @contextmanager
    def exclusive(self) -> Iterator[None]:
        self._prepare_directory()
        descriptor = os.open(self._lock_path, os.O_RDWR | os.O_CREAT, PRIVATE_FILE)
        try:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise AuditLogBusyError(
                    f"another run holds {self._lock_path}; wait for it to finish"
                ) from error
            try:
                yield
            finally:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
        finally:
            os.close(descriptor)

    def _prepare_directory(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=PRIVATE_DIRECTORY)
