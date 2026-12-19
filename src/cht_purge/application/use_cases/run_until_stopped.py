from __future__ import annotations

import dataclasses
from collections.abc import Callable
from dataclasses import dataclass

from cht_purge.application.ports import (
    AuditLog,
    CandidateSource,
    Clock,
    UnexpectedResponseError,
)
from cht_purge.application.settings import PurgeSettings
from cht_purge.domain.audit import BatchRecord, RunRecord
from cht_purge.domain.candidates import CandidateSlice
from cht_purge.domain.run import CandidateSourceChangedError, PurgeRun, RunMode
from cht_purge.domain.stop import Stop, StopReason

from .check_health import CheckHealth, HealthReport
from .execute_next_batch import ExecuteNextBatch
from .plan_run import PlanRun


@dataclass(frozen=True)
class RunReport:
    run_id: str | None
    mode: RunMode
    records: tuple[BatchRecord, ...]
    stop: Stop | None
    preflight: HealthReport | None


class RunUntilStopped:
    """Hold the target, check health, then run batches with a pause between them until a stop."""

    def __init__(
        self,
        plan: PlanRun,
        execute_batch: ExecuteNextBatch,
        check_health: CheckHealth,
        source: CandidateSource,
        audit: AuditLog,
        clock: Clock,
        settings: PurgeSettings,
    ) -> None:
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
    ) -> RunReport:
        with self._audit.exclusive():
            try:
                run = self._plan.execute(mode, max_batches)
            except CandidateSourceChangedError as error:
                stop = Stop(StopReason.CANDIDATE_SOURCE_CHANGED, str(error))
                return RunReport(None, mode, (), stop, None)
            started = RunRecord(
                run_id=run.run_id,
                target=run.target,
                mode=mode,
                max_batches=max_batches,
                started_at=self._clock.now(),
                source_fingerprint=run.source_fingerprint,
            )
            self._audit.start_run(started)
            records: list[BatchRecord] = []
            try:
                preflight = self._loop(run, records, on_batch)
            except KeyboardInterrupt:
                run.halt(Stop(StopReason.INTERRUPTED, "interrupted by the operator"))
                self._finish(started, run)
                raise
            self._finish(started, run)
            return RunReport(run.run_id, mode, tuple(records), run.stop, preflight)

    def _loop(
        self,
        run: PurgeRun,
        records: list[BatchRecord],
        on_batch: Callable[[BatchRecord], None] | None,
    ) -> HealthReport | None:
        pace = self._settings.pace
        preflight: HealthReport | None = None
        while run.stop is None:
            candidates = self._next(run, pace.batch_size.value)
            if candidates is None:
                break
            if preflight is None:
                preflight = self._check_health.execute()
                if not preflight.healthy:
                    run.halt(preflight.stops[0])
                    break
            record = self._execute_batch.execute(run, candidates, pace)
            records.append(record)
            if on_batch is not None:
                on_batch(record)
            if run.stop is None:
                self._clock.sleep(pace.pause_seconds)
        return preflight

    def _next(self, run: PurgeRun, limit: int) -> CandidateSlice | None:
        try:
            candidates = self._source.next_pending(self._settings.target, run.cursor, limit)
        except UnexpectedResponseError as error:
            run.halt(Stop(StopReason.UNEXPECTED_RESPONSE, str(error)))
            return None
        if candidates is None:
            run.halt(Stop(StopReason.CANDIDATES_EXHAUSTED, "no pending candidate left"))
        return candidates

    def _finish(self, started: RunRecord, run: PurgeRun) -> None:
        self._audit.finish_run(
            dataclasses.replace(
                started, finished_at=self._clock.now(), stop=run.stop, batches=run.batches_done
            )
        )
