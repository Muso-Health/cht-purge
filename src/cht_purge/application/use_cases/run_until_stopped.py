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
from cht_purge.application.timing import PhaseTimer
from cht_purge.domain.audit import BatchRecord, RunRecord
from cht_purge.domain.batch import PurgeLimits
from cht_purge.domain.candidates import CandidateSlice, PartitionLimit
from cht_purge.domain.pace import Pace
from cht_purge.domain.run import CandidateSourceChangedError, PurgeRun, RunMode
from cht_purge.domain.schedule import WaitUntil, WhenClosed, WindowSpan, gate
from cht_purge.domain.stop import Stop, StopReason
from cht_purge.domain.timing import Phase, RunTiming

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
    batches: int = 0
    """Every batch the run made, its record kept or not."""
    purged: int = 0
    started_at: datetime | None = None
    finished_at: datetime | None = None
    timing: RunTiming | None = None
    records_error: str | None = None
    """Why a batch or the run could no longer be recorded, if that happened."""
    server_limits: PurgeLimits | None = None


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
            limits = self._execute_batch.read_server_limits()
            refusal = limits.refuses(self._settings.largest_batch_size)
            if refusal is not None:
                stop = Stop(StopReason.BATCH_SIZE_OVER_SERVER_LIMIT, refusal)
                return RunReport(None, mode, (), stop, None, abandoned, server_limits=limits)
            try:
                run = self._plan.execute(mode, max_batches)
            except CandidateSourceChangedError as error:
                stop = Stop(StopReason.CANDIDATE_SOURCE_CHANGED, str(error))
                return RunReport(None, mode, (), stop, None, abandoned, server_limits=limits)
            now = self._clock.now()
            timer = PhaseTimer(self._clock)
            started = RunRecord(
                run_id=run.run_id,
                target=run.target,
                mode=mode,
                max_batches=max_batches,
                started_at=now,
                source_fingerprint=run.source_fingerprint,
                window_outlook=self._outlook(now),
            )
            with timer.measure(Phase.STATE):
                self._audit.start_run(started)
            records: list[BatchRecord] = []
            preflight: HealthReport | None = None
            records_error: str | None = None
            hooks = _Hooks(when_closed, up_to, on_batch, on_wait)
            try:
                preflight = self._loop(run, records, hooks, timer)
            except AuditLogUnavailableError as error:
                records_error = str(error)
                run.halt(Stop(StopReason.RECORDS_UNAVAILABLE, records_error))
            except KeyboardInterrupt:
                run.halt(Stop(StopReason.INTERRUPTED, "interrupted by the operator"))
                self._finish(started, run, timer)
                raise
            finished = self._finish(started, run, timer)
            return RunReport(
                run.run_id,
                mode,
                tuple(records),
                run.stop,
                preflight,
                abandoned,
                run.retries,
                batches=run.batches_done,
                purged=run.purged,
                started_at=started.started_at,
                finished_at=finished.finished_at,
                timing=finished.timing,
                records_error=records_error,
                server_limits=limits,
            )

    def _loop(
        self, run: PurgeRun, records: list[BatchRecord], hooks: _Hooks, timer: PhaseTimer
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
                with timer.measure(Phase.WAITING):
                    sleep_until(self._clock, decision.moment)
                preflight = None
                continue
            with timer.measure(Phase.STATE):
                candidates = self._next(run, decision.pace.batch_size.value, hooks.up_to)
            if candidates is None:
                break
            if preflight is None:
                with timer.measure(Phase.HEALTH):
                    preflight = last_preflight = self._check_health.execute()
                self._count_retries(run)
                if not preflight.healthy:
                    run.halt(preflight.stops[0])
                    break
            record = self._batch(run, candidates, decision.pace, decision.window, timer)
            records.append(record)
            if hooks.on_batch is not None:
                hooks.on_batch(record)
            if run.stop is None:
                with timer.measure(Phase.PAUSE):
                    self._clock.sleep(decision.pace.pause_seconds)
        return last_preflight

    def _batch(
        self,
        run: PurgeRun,
        candidates: CandidateSlice,
        pace: Pace,
        window: str | None,
        timer: PhaseTimer,
    ) -> BatchRecord:
        """The batch's own phases, plus the recording of its record as state recording."""
        started, number = self._clock.monotonic(), run.next_batch_number
        try:
            record = self._execute_batch.execute(run, candidates, pace, window)
        except AuditLogUnavailableError:
            last = run.last_record
            self._account(last if last and last.batch_number == number else None, started, timer)
            raise
        self._account(record, started, timer)
        return record

    def _account(self, record: BatchRecord | None, started: float, timer: PhaseTimer) -> None:
        took = self._clock.monotonic() - started
        if record is None:
            timer.add(Phase.STATE, took)
            return
        timer.include(record.phases)
        timer.add(Phase.STATE, took - (record.duration_seconds or 0.0))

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

    def _finish(self, started: RunRecord, run: PurgeRun, timer: PhaseTimer) -> RunRecord:
        """If the end cannot be recorded, the next run of the target records it as abandoned."""
        now = self._clock.now()
        self._count_retries(run)
        finished = dataclasses.replace(
            started,
            finished_at=now,
            stop=run.stop,
            batches=run.batches_done,
            retries=run.retries,
            purged=run.purged,
            timing=RunTiming.of(timer.elapsed, timer.times),
            window_outlook=self._outlook(now),
        )
        with contextlib.suppress(AuditLogUnavailableError):
            self._audit.finish_run(finished)
        return finished
