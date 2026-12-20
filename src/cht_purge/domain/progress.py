"""Progress, throughput and alerts."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from .audit import BatchRecord, RunRecord
from .batch import DiscardKind
from .outcome_status import OutcomeStatus
from .run import Checkpoint
from .run_mode import RunMode
from .stop import Stop


@dataclass(frozen=True)
class PartitionProgress:
    key: str
    total: int
    purged: int
    absent: int
    skipped: int
    pending: int

    @property
    def done(self) -> int:
        return self.purged + self.absent + self.skipped

    @property
    def percent(self) -> float:
        return 100.0 if self.total == 0 else round(100.0 * self.done / self.total, 2)


@dataclass(frozen=True)
class Rate:
    candidates_per_hour: float
    purged_per_hour: float


@dataclass(frozen=True)
class Alert:
    at: datetime
    run_id: str
    mode: RunMode
    stop: Stop


@dataclass(frozen=True)
class StatusSummary:
    partitions: tuple[PartitionProgress, ...]
    rate: Rate | None
    estimated_remaining: timedelta | None
    estimated_completion: datetime | None
    last_alerts: tuple[Alert, ...]
    last_stop: Stop | None
    last_run_unfinished: bool
    last_run: RunRecord | None = None

    @property
    def total_pending(self) -> int:
        return sum(p.pending for p in self.partitions)


_ABSENT_KINDS = {DiscardKind.MISSING, DiscardKind.DELETED}
_SKIPPED_KINDS = {DiscardKind.INELIGIBLE, DiscardKind.RESERVED}


def file_progress(
    sizes: Mapping[str, int], records: Iterable[BatchRecord]
) -> tuple[PartitionProgress, ...]:
    """Progress of a source without state of its own, from the batches that moved its checkpoint."""
    records = list(records)
    checkpoint = Checkpoint.from_records(records)
    counts: dict[str, Counter[OutcomeStatus]] = {key: Counter() for key in sizes}
    for record in records:
        if record.mode is not RunMode.EXECUTE or record.consumed == 0:
            continue
        tally = counts.setdefault(record.partition, Counter())
        tally[OutcomeStatus.PURGED] += len(record.purged)
        for item in record.discarded:
            if item.kind in _ABSENT_KINDS:
                tally[OutcomeStatus.ABSENT] += 1
            elif item.kind in _SKIPPED_KINDS:
                tally[OutcomeStatus.SKIPPED] += 1
    return tuple(
        PartitionProgress(
            key=key,
            total=size,
            purged=counts[key][OutcomeStatus.PURGED],
            absent=counts[key][OutcomeStatus.ABSENT],
            skipped=counts[key][OutcomeStatus.SKIPPED],
            pending=max(0, size - checkpoint.offset(key)),
        )
        for key, size in sizes.items()
    )


def _executed(records: Iterable[BatchRecord]) -> list[BatchRecord]:
    return [r for r in records if r.mode is RunMode.EXECUTE]


def last_batch_number(records: Iterable[BatchRecord]) -> int:
    return max((r.batch_number for r in _executed(records)), default=0)


def recorded_fingerprint(records: Iterable[BatchRecord]) -> str | None:
    executed = _executed(records)
    return executed[-1].source_fingerprint if executed else None


RATE_WINDOW_BATCHES = 100


def latest_run_batches(
    records: Iterable[BatchRecord], limit: int = RATE_WINDOW_BATCHES
) -> tuple[BatchRecord, ...]:
    executed = _executed(records)
    if not executed:
        return ()
    latest = executed[-1].run_id
    return tuple(r for r in executed if r.run_id == latest)[-limit:]


def alerts_of(runs: Iterable[RunRecord], *, limit: int) -> tuple[Alert, ...]:
    alerts = [
        Alert(run.finished_at or run.started_at, run.run_id, run.mode, run.stop)
        for run in runs
        if run.stop is not None and run.stop.reason.is_alert
    ]
    alerts.sort(key=lambda alert: alert.at, reverse=True)
    return tuple(alerts[:limit])


def _rate(batches: Sequence[BatchRecord]) -> Rate | None:
    if not batches:
        return None
    hours = (batches[-1].finished_at - batches[0].started_at).total_seconds() / 3600
    if hours <= 0:
        return None
    consumed = sum(r.consumed for r in batches)
    purged = sum(len(r.purged) for r in batches)
    return Rate(consumed / hours, purged / hours)


def summarize(
    partitions: Sequence[PartitionProgress],
    latest_batches: Sequence[BatchRecord],
    *,
    alerts: Sequence[Alert],
    last_run: RunRecord | None,
) -> StatusSummary:
    rate = _rate(latest_batches)
    pending = sum(p.pending for p in partitions)
    estimated_remaining: timedelta | None = None
    estimated_completion: datetime | None = None
    if rate is not None and rate.candidates_per_hour > 0:
        estimated_remaining = timedelta(hours=pending / rate.candidates_per_hour)
        estimated_completion = latest_batches[-1].finished_at + estimated_remaining
    return StatusSummary(
        partitions=tuple(partitions),
        rate=rate,
        estimated_remaining=estimated_remaining,
        estimated_completion=estimated_completion,
        last_alerts=tuple(alerts),
        last_stop=last_run.stop if last_run else None,
        last_run_unfinished=last_run is not None and last_run.finished_at is None,
        last_run=last_run,
    )
