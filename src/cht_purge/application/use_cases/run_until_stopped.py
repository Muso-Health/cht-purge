from __future__ import annotations

import contextlib
import dataclasses
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from cht_purge.application.monitoring import read_space, sleep_until
from cht_purge.application.ports import (
    AuditLog,
    AuditLogUnavailableError,
    CandidateSource,
    Clock,
    ClusterHealthProbe,
    DocumentStore,
    IndexMonitor,
    RetryCounter,
    UnavailableError,
    UnexpectedResponseError,
)
from cht_purge.application.settings import PurgeSettings
from cht_purge.application.timing import PhaseTimer
from cht_purge.domain.audit import BatchRecord, RunRecord
from cht_purge.domain.batch import PurgeLimits
from cht_purge.domain.candidates import CandidateSlice, PartitionLimit
from cht_purge.domain.compaction import (
    CompactionLog,
    CompactionProgress,
    CompactionSighting,
    CompactionWait,
    CompactionWaitEnd,
    StalledCompaction,
    WaitOutcome,
    WaitVerdict,
)
from cht_purge.domain.health import ActiveTask, HealthSnapshot
from cht_purge.domain.indexes import ForcedUpdateTotals
from cht_purge.domain.pace import Pace, PaceOverride
from cht_purge.domain.run import BatchResult, CandidateSourceChangedError, PurgeRun, RunMode
from cht_purge.domain.schedule import Proceed, WaitUntil, WhenClosed, WindowSpan, gate
from cht_purge.domain.space import SpaceReading
from cht_purge.domain.stop import Stop, StopReason
from cht_purge.domain.timing import CatchUpWaits, Phase, RunTiming

from .check_health import CheckHealth, HealthReport
from .execute_next_batch import ExecuteNextBatch
from .plan_run import PlanRun

CompactionWaitStart = Callable[[tuple[ActiveTask, ...], tuple[StalledCompaction, ...]], None]
"""Called when a wait begins, with the compactions it waits for and those it ignores as
stalled."""


@dataclass(frozen=True)
class _Hooks:
    when_closed: WhenClosed
    up_to: PartitionLimit | None
    on_batch: Callable[[BatchRecord], None] | None
    on_wait: Callable[[datetime], None] | None
    on_compaction: CompactionWaitStart | None
    on_compaction_end: Callable[[CompactionWaitEnd], None] | None
    on_compaction_stalled: Callable[[tuple[StalledCompaction, ...]], None] | None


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
    batch_results: tuple[tuple[BatchResult, int], ...] = ()
    """How many of those batches came to each result."""
    started_at: datetime | None = None
    finished_at: datetime | None = None
    timing: RunTiming | None = None
    records_error: str | None = None
    """Why a batch or the run could no longer be recorded, if that happened."""
    server_limits: PurgeLimits | None = None
    compactions: tuple[CompactionSighting, ...] = ()
    space_start: SpaceReading | None = None
    space_end: SpaceReading | None = None
    paces: tuple[Pace, ...] = ()
    pace_override: PaceOverride | None = None
    catch_up_waits: CatchUpWaits | None = None
    forced_updates: ForcedUpdateTotals = field(default_factory=ForcedUpdateTotals)


class RunUntilStopped:
    """Hold the target, then run batches inside operating windows, with a health check before the
    first batch and after every wait, and a pause between batches, until a stop. With a partition
    limit, no batch starts in a partition beyond it. Compactions of the target database are
    recorded; under a waiting policy, no batch starts while one runs."""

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
        cluster: ClusterHealthProbe,
        store: DocumentStore,
        monitor: IndexMonitor,
        retries: RetryCounter | None = None,
    ) -> None:
        self._cluster = cluster
        self._store = store
        self._monitor = monitor
        self._compactions = CompactionLog(settings.database)
        self._progress = CompactionProgress(settings.compaction.stalled_after_seconds)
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
        on_compaction: CompactionWaitStart | None = None,
        on_compaction_end: Callable[[CompactionWaitEnd], None] | None = None,
        on_compaction_stalled: Callable[[tuple[StalledCompaction, ...]], None] | None = None,
    ) -> RunReport:
        """``on_compaction_stalled``: called when a check first ignores a compaction as
        stalled, and again if it stalls once more after progressing."""
        self._compactions = CompactionLog(self._settings.database)
        self._progress = CompactionProgress(self._settings.compaction.stalled_after_seconds)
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
            timer = PhaseTimer(self._clock)
            with timer.measure(Phase.HEALTH):
                space_start = self._read_space()
            now = self._clock.now()
            started = RunRecord(
                run_id=run.run_id,
                target=run.target,
                mode=mode,
                max_batches=max_batches,
                started_at=now,
                source_fingerprint=run.source_fingerprint,
                window_outlook=self._outlook(now),
                space_start=space_start,
                pace_override=self._settings.pace_override,
            )
            with timer.measure(Phase.STATE):
                self._audit.start_run(started)
            records: list[BatchRecord] = []
            preflight: HealthReport | None = None
            records_error: str | None = None
            hooks = _Hooks(
                when_closed,
                up_to,
                on_batch,
                on_wait,
                on_compaction,
                on_compaction_end,
                on_compaction_stalled,
            )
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
                batch_results=run.batch_results,
                started_at=started.started_at,
                finished_at=finished.finished_at,
                timing=finished.timing,
                records_error=records_error,
                server_limits=limits,
                compactions=finished.compactions,
                space_start=finished.space_start,
                space_end=finished.space_end,
                paces=finished.paces,
                pace_override=finished.pace_override,
                catch_up_waits=run.catch_up_waits,
                forced_updates=ForcedUpdateTotals(
                    enabled=self._settings.forced_update.enabled and mode is RunMode.EXECUTE,
                    batches=run.forced_batches,
                    attempts=run.forced_updates.attempts,
                    timeouts=run.forced_updates.timeouts,
                    disabled=run.forced_updates.disabled,
                    refused=run.forced_updates.refused,
                ),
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
                self._wait_for_window(decision, hooks, timer)
                preflight = None
                continue
            with timer.measure(Phase.STATE):
                candidates = self._next(run, decision.pace.batch_size.value, hooks.up_to)
            if candidates is None:
                break
            if settings.compaction.waits and self._await_compactions(run, deadline, hooks, timer):
                preflight = None
                continue
            if preflight is None:
                preflight = last_preflight = self._preflight(run, timer)
                if not preflight.healthy:
                    break
            record = self._batch(run, candidates, decision.pace, decision.window, timer)
            records.append(record)
            if hooks.on_batch is not None:
                hooks.on_batch(record)
            if run.stop is None:
                with timer.measure(Phase.PAUSE):
                    self._clock.sleep(decision.pace.pause_seconds)
        return last_preflight

    def _wait_for_window(self, decision: WaitUntil, hooks: _Hooks, timer: PhaseTimer) -> None:
        if hooks.on_wait is not None:
            hooks.on_wait(decision.moment)
        with timer.measure(Phase.WAITING):
            sleep_until(self._clock, decision.moment)

    def _observe(self, snapshot: HealthSnapshot | None) -> None:
        if snapshot is not None:
            self._compactions.observe(snapshot.taken_at, snapshot.cluster.active_tasks)

    def _preflight(self, run: PurgeRun, timer: PhaseTimer) -> HealthReport:
        with timer.measure(Phase.HEALTH):
            report = self._check_health.execute()
        self._count_retries(run)
        self._observe(report.snapshot)
        if not report.healthy:
            run.halt(report.stops[0])
        return report

    def _await_compactions(
        self, run: PurgeRun, deadline: datetime | None, hooks: _Hooks, timer: PhaseTimer
    ) -> bool:
        """Hold the next batch while a compaction the policy waits for runs on the database.

        True when the caller must look again before any batch: it waited, so the window and
        the health come first, or it stopped the run. A wait of one kind longer than its
        maximum stops the run. A compaction that has stalled is not waited for. Tasks that
        cannot be read for now count as still blocking; an answer that is refused or malformed
        stops the run.
        """
        wait = CompactionWait(self._settings.compaction, self._settings.database, self._progress)
        started: float | None = None
        outcome = WaitOutcome.CUT_SHORT
        try:
            while True:
                verdict = self._read_compactions(run, wait, timer)
                if wait.newly_stalled and hooks.on_compaction_stalled is not None:
                    hooks.on_compaction_stalled(wait.newly_stalled)
                if verdict is WaitVerdict.GO:
                    outcome = WaitOutcome.RESUMED
                    return wait.held
                if verdict is WaitVerdict.EXCEEDED:
                    outcome = WaitOutcome.EXCEEDED
                    run.halt(Stop(StopReason.COMPACTION_WAIT_EXCEEDED, wait.exceeded_detail))
                if run.stop is not None or not self._window_open(deadline, hooks):
                    return True
                if started is None:
                    started = self._clock.monotonic()
                    if hooks.on_compaction is not None:
                        hooks.on_compaction(wait.blocking, wait.stalled)
                with timer.measure(Phase.WAITING):
                    self._clock.sleep(self._settings.compaction.poll_seconds)
        finally:
            if started is not None and hooks.on_compaction_end is not None:
                waited = self._clock.monotonic() - started
                end = CompactionWaitEnd(outcome, waited, wait.readings, wait.ignored)
                hooks.on_compaction_end(end)

    def _read_compactions(
        self, run: PurgeRun, wait: CompactionWait, timer: PhaseTimer
    ) -> WaitVerdict:
        """One reading of the running tasks; a refused or malformed answer stops the run."""
        tasks: tuple[ActiveTask, ...] | None = None
        try:
            with timer.measure(Phase.HEALTH):
                tasks = self._cluster.active_tasks()
        except UnavailableError:
            pass
        except UnexpectedResponseError as error:
            run.halt(Stop(StopReason.UNEXPECTED_RESPONSE, str(error)))
            return WaitVerdict.HOLD
        verdict = wait.read(tasks, self._clock.monotonic())
        if tasks is not None:
            self._compactions.observe(self._clock.now(), tasks, wait.stalled)
        return verdict

    def _window_open(self, deadline: datetime | None, hooks: _Hooks) -> bool:
        decision = gate(
            self._settings.schedule,
            self._settings.pace,
            self._clock.now(),
            deadline,
            when_closed=hooks.when_closed,
        )
        return isinstance(decision, Proceed)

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
        self._observe(record.health)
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

    def _read_space(self) -> SpaceReading | None:
        return read_space(self._store, self._monitor, self._clock, self._settings)

    def _finish(self, started: RunRecord, run: PurgeRun, timer: PhaseTimer) -> RunRecord:
        """If the end cannot be recorded, the next run of the target records it as abandoned."""
        with timer.measure(Phase.HEALTH):
            space_end = self._read_space()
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
            compactions=self._compactions.sightings,
            space_end=space_end,
            paces=run.paces,
        )
        with contextlib.suppress(AuditLogUnavailableError):
            self._audit.finish_run(finished)
        return finished
