"""Progress, throughput and alerts derived from the audit records."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from .audit import BatchRecord
from .run import Checkpoint, Partition
from .run_mode import RunMode
from .stop import Stop


@dataclass(frozen=True)
class PartitionProgress:
    key: str
    total: int
    consumed: int
    purged: int

    @property
    def remaining(self) -> int:
        return max(0, self.total - self.consumed)

    @property
    def percent(self) -> float:
        return 100.0 if self.total == 0 else round(100.0 * self.consumed / self.total, 2)


@dataclass(frozen=True)
class Rate:
    candidates_per_hour: float
    purged_per_hour: float


@dataclass(frozen=True)
class Alert:
    at: datetime
    run_id: str
    mode: RunMode
    batch_number: int
    stop: Stop


@dataclass(frozen=True)
class StatusSummary:
    partitions: tuple[PartitionProgress, ...]
    rate: Rate | None
    estimated_remaining: timedelta | None
    estimated_completion: datetime | None
    last_alerts: tuple[Alert, ...]
    last_stop: Stop | None

    @property
    def total_remaining(self) -> int:
        return sum(p.remaining for p in self.partitions)


def _rate(records: Sequence[BatchRecord]) -> tuple[Rate | None, datetime | None]:
    executed = [r for r in records if r.mode is RunMode.EXECUTE]
    if not executed:
        return None, None
    latest_run = [r for r in executed if r.run_id == executed[-1].run_id]
    span = latest_run[-1].finished_at - latest_run[0].started_at
    hours = span.total_seconds() / 3600
    if hours <= 0:
        return None, latest_run[-1].finished_at
    consumed = sum(r.consumed for r in latest_run)
    purged = sum(len(r.purged) for r in latest_run)
    return Rate(consumed / hours, purged / hours), latest_run[-1].finished_at


def summarize(
    partitions: Sequence[Partition], records: Sequence[BatchRecord], *, alert_limit: int = 5
) -> StatusSummary:
    checkpoint = Checkpoint.from_records(records)
    progress = tuple(
        PartitionProgress(
            p.key, p.size, min(checkpoint.offset(p.key), p.size), checkpoint.purged(p.key)
        )
        for p in partitions
    )
    rate, last_finished = _rate(records)
    remaining = sum(p.remaining for p in progress)
    estimated_remaining: timedelta | None = None
    estimated_completion: datetime | None = None
    if rate is not None and rate.candidates_per_hour > 0 and last_finished is not None:
        estimated_remaining = timedelta(hours=remaining / rate.candidates_per_hour)
        estimated_completion = last_finished + estimated_remaining
    alerts = tuple(
        Alert(r.finished_at, r.run_id, r.mode, r.batch_number, r.stop)
        for r in reversed(records)
        if r.stop is not None and r.stop.reason.is_alert
    )[:alert_limit]
    last_stop = next((r.stop for r in reversed(records) if r.stop is not None), None)
    return StatusSummary(
        progress, rate, estimated_remaining, estimated_completion, alerts, last_stop
    )
