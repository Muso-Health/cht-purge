from __future__ import annotations

import contextlib
import dataclasses
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta

from cht_purge.application.monitoring import sleep_until
from cht_purge.application.ports import (
    AuditLog,
    AuditLogUnavailableError,
    CandidateSource,
    Clock,
    RetryCounter,
    UnexpectedResponseError,
)
from cht_purge.application.settings import PurgeSettings
from cht_purge.domain.audit import BatchRecord, RunRecord
from cht_purge.domain.candidates import CandidateSlice, PartitionLimit
from cht_purge.domain.run import CandidateSourceChangedError, PurgeRun, RunMode
from cht_purge.domain.schedule import WaitUntil, WhenClosed, WindowSpan, gate
from cht_purge.domain.stop import Stop, StopReason

from .check_health import CheckHealth, HealthReport
from .execute_next_batch import ExecuteNextBatch
from .plan_run import PlanRun


@dataclass(frozen=True)
class _Hooks:
    when_closed: WhenClosed
    up_to: PartitionLimit | None
    on_batch: Callable[[BatchRecord], None] | None
    on_wait: Callable[[datetime], None] | None


@dataclass(frozen=True)
class RunReport:
    run_id: str | None
    mode: RunMode
    records: tuple[BatchRecord, ...]
    stop: Stop | None
    preflight: HealthReport | None
    abandoned: tuple[str, ...] = ()
    retries: int = 0


class RunUntilStopped:
    """Hold the target, then run batches inside operating windows, with a health check before the
    first batch and after every wait, and a pause between batches, until a stop. With a partition
    limit, no batch starts in a partition beyond it."""

    def __init__(
        self,
        plan: PlanRun,
        execute_batch: ExecuteNextBatch,
        check_health: CheckHealth,
        source: CandidateSource,
        audit: AuditLog,
        clock: Clock,
        settings: PurgeSettings,
        *,
        retries: RetryCounter | None = None,
    ) -> None:
        self._retries = retries
        self._plan = plan
        self._execute_batch = execute_batch
        self._check_health = check_health
        self._source = source
        self._audit = audit
        self._clock = clock
        self._settings = settings

    def execute(
        self,
        mode: RunMode,
        max_batches: int | None,
        on_batch: Callable[[BatchRecord], None] | None = None,
        *,
        when_closed: WhenClosed = WhenClosed.STOP,
        on_wait: Callable[[datetime], None] | None = None,
        up_to: PartitionLimit | None = None,
    ) -> RunReport:
        with self._audit.exclusive():
            abandoned = self._audit.abandon_unfinished(self._clock.now())
            try:
                run = self._plan.execute(mode, max_batches)
            except CandidateSourceChangedError as error:
                stop = Stop(StopReason.CANDIDATE_SOURCE_CHANGED, str(error))
                return RunReport(None, mode, (), stop, None, abandoned)
            now = self._clock.now()
            started = RunRecord(
                run_id=run.run_id,
                target=run.target,
                mode=mode,
                max_batches=max_batches,
                started_at=now,
                source_fingerprint=run.source_fingerprint,
                window_outlook=self._outlook(now),
            )
            self._audit.start_run(started)
            records: list[BatchRecord] = []
            preflight: HealthReport | None = None
            try:
                preflight = self._loop(run, records, _Hooks(when_closed, up_to, on_batch, on_wait))
            except AuditLogUnavailableError as error:
                run.halt(Stop(StopReason.RECORDS_UNAVAILABLE, str(error)))
            except KeyboardInterrupt:
                run.halt(Stop(StopReason.INTERRUPTED, "interrupted by the operator"))
                self._finish(started, run)
                raise
            self._finish(started, run)
            return RunReport(
                run.run_id, mode, tuple(records), run.stop, preflight, abandoned, run.retries
            )

    def _loop(
        self, run: PurgeRun, records: list[BatchRecord], hooks: _Hooks
    ) -> HealthReport | None:
        settings = self._settings
        deadline = None
        if settings.max_run_seconds is not None:
            deadline = self._clock.now() + timedelta(seconds=settings.max_run_seconds)
        preflight: HealthReport | None = None
        last_preflight: HealthReport | None = None
        while run.stop is None:
            decision = gate(
                settings.schedule,
                settings.pace,
                self._clock.now(),
                deadline,
                when_closed=hooks.when_closed,
            )
            if isinstance(decision, Stop):
                run.halt(decision)
                break
            if isinstance(decision, WaitUntil):
                if hooks.on_wait is not None:
                    hooks.on_wait(decision.moment)
                sleep_until(self._clock, decision.moment)
                preflight = None
                continue
            candidates = self._next(run, decision.pace.batch_size.value, hooks.up_to)
            if candidates is None:
                break
            if preflight is None:
                preflight = last_preflight = self._check_health.execute()
                self._count_retries(run)
                if not preflight.healthy:
                    run.halt(preflight.stops[0])
                    break
            record = self._execute_batch.execute(run, candidates, decision.pace, decision.window)
            records.append(record)
            if hooks.on_batch is not None:
                hooks.on_batch(record)
            if run.stop is None:
                self._clock.sleep(decision.pace.pause_seconds)
        return last_preflight

    def _next(
        self, run: PurgeRun, limit: int, up_to: PartitionLimit | None
    ) -> CandidateSlice | None:
        try:
            candidates = self._source.next_pending(self._settings.target, run.cursor, limit)
        except UnexpectedResponseError as error:
            run.halt(Stop(StopReason.UNEXPECTED_RESPONSE, str(error)))
            return None
        if candidates is None:
            run.halt(Stop(StopReason.CANDIDATES_EXHAUSTED, "no pending candidate left"))
        elif up_to is not None and not up_to.admits(candidates.partition):
            detail = (
                f"nothing pending up to partition {up_to.last}; "
                f"the next pending candidate is in partition {candidates.partition}"
            )
            run.halt(Stop(StopReason.PARTITION_LIMIT_REACHED, detail))
            return None
        return candidates

    def _count_retries(self, run: PurgeRun) -> None:
        if self._retries is not None:
            run.count_retries(len(self._retries.drain()))

    def _outlook(self, moment: datetime) -> WindowSpan | None:
        schedule = self._settings.schedule
        return schedule.outlook(moment) if schedule is not None else None

    def _finish(self, started: RunRecord, run: PurgeRun) -> None:
        """If the end cannot be recorded, the next run of the target records it as abandoned."""
        now = self._clock.now()
        self._count_retries(run)
        finished = dataclasses.replace(
            started,
            finished_at=now,
            stop=run.stop,
            batches=run.batches_done,
            retries=run.retries,
            window_outlook=self._outlook(now),
        )
        with contextlib.suppress(AuditLogUnavailableError):
            self._audit.finish_run(finished)
