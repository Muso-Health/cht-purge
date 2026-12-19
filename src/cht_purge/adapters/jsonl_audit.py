"""Append-only audit log: one JSON object per line (runs and batches), fsynced after each."""

from __future__ import annotations

import dataclasses
import fcntl
import json
import os
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

from cht_purge.application.ports import AuditLogBusyError
from cht_purge.domain.audit import BatchRecord, RunRecord
from cht_purge.domain.progress import (
    Alert,
    alerts_of,
    last_batch_number,
    latest_run_batches,
    recorded_fingerprint,
)
from cht_purge.domain.stop import abandoned

from .audit_codec import decode, decode_run, encode, encode_run, is_run

PRIVATE_FILE = 0o600
PRIVATE_DIRECTORY = 0o700


class AuditLogError(Exception):
    """The audit log cannot be read; it must be inspected before any further run."""


class JsonlAuditLog:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock_path = path.with_name(path.name + ".lock")

    def records(self) -> tuple[BatchRecord, ...]:
        return tuple(item for item in self._read() if isinstance(item, BatchRecord))

    def runs(self) -> tuple[RunRecord, ...]:
        runs: dict[str, RunRecord] = {}
        for item in self._read():
            if isinstance(item, RunRecord):
                runs[item.run_id] = item
        return tuple(runs.values())

    def _read(self) -> list[BatchRecord | RunRecord]:
        if not self.path.exists():
            return []
        items: list[BatchRecord | RunRecord] = []
        with self.path.open(encoding="utf-8") as handle:
            for number, line in enumerate(handle, start=1):
                if not line.strip():
                    continue
                try:
                    data = json.loads(line)
                    items.append(decode_run(data) if is_run(data) else decode(data))
                except (ValueError, KeyError, TypeError) as error:
                    raise AuditLogError(f"{self.path}: line {number}: {error}") from error
        return items

    def start_run(self, run: RunRecord) -> None:
        self._write(encode_run(run))

    def finish_run(self, run: RunRecord) -> None:
        self._write(encode_run(run))

    def append(self, record: BatchRecord) -> None:
        self._write(encode(record))

    def last_batch_number(self) -> int:
        return last_batch_number(self.records())

    def recorded_fingerprint(self) -> str | None:
        return recorded_fingerprint(self.records())

    def latest_run_batches(self, limit: int) -> tuple[BatchRecord, ...]:
        return latest_run_batches(self.records(), limit)

    def abandon_unfinished(self, at: datetime) -> tuple[str, ...]:
        closed = []
        for run in self.runs():
            if run.finished_at is None:
                self.finish_run(dataclasses.replace(run, finished_at=at, stop=abandoned()))
                closed.append(run.run_id)
        return tuple(closed)

    def recent_alerts(self, limit: int) -> tuple[Alert, ...]:
        return alerts_of(self.runs(), limit=limit)

    def last_run(self) -> RunRecord | None:
        runs = self.runs()
        return runs[-1] if runs else None

    def _write(self, data: dict[str, Any]) -> None:
        self._prepare_directory()
        line = json.dumps(data, ensure_ascii=False, separators=(",", ":")) + "\n"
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
