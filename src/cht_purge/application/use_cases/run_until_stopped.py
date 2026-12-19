from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from cht_purge.application.ports import AuditLog, Clock
from cht_purge.application.settings import PurgeSettings
from cht_purge.domain.audit import BatchRecord
from cht_purge.domain.run import CandidateSourceChangedError, RunMode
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
    """Check health, then run batches with a pause between them until a stop condition."""

    def __init__(
        self,
        plan: PlanRun,
        execute_batch: ExecuteNextBatch,
        check_health: CheckHealth,
        audit: AuditLog,
        clock: Clock,
        settings: PurgeSettings,
    ) -> None:
        self._plan = plan
        self._execute_batch = execute_batch
        self._check_health = check_health
        self._audit = audit
        self._clock = clock
        self._settings = settings

    def execute(
        self,
        mode: RunMode,
        max_batches: int,
        on_batch: Callable[[BatchRecord], None] | None = None,
    ) -> RunReport:
        with self._audit.exclusive():
            try:
                run = self._plan.execute(mode, max_batches)
            except CandidateSourceChangedError as error:
                stop = Stop(StopReason.CANDIDATE_SOURCE_CHANGED, str(error))
                return RunReport(None, mode, (), stop, None)
            if run.next_position() is None:
                return RunReport(run.run_id, mode, (), run.stop, None)

            preflight = self._check_health.execute()
            if not preflight.healthy:
                run.halt(preflight.stops[0])
                return RunReport(run.run_id, mode, (), run.stop, preflight)

            records: list[BatchRecord] = []
            while run.next_position() is not None:
                record = self._execute_batch.execute(run)
                records.append(record)
                if on_batch is not None:
                    on_batch(record)
                if run.stop is None:
                    self._clock.sleep(self._settings.pause_seconds)
            return RunReport(run.run_id, mode, tuple(records), run.stop, preflight)
