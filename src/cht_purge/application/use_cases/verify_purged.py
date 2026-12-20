from __future__ import annotations

import contextlib
import dataclasses
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from cht_purge.application.monitoring import health_after, sleep_until
from cht_purge.application.ports import (
    ApplicationHealthProbe,
    AuditLog,
    AuditLogUnavailableError,
    Clock,
    ClusterHealthProbe,
    DocumentPresence,
    RetryCounter,
    UnexpectedResponseError,
    VerificationLog,
    VerificationSource,
)
from cht_purge.application.settings import PurgeSettings, VerificationSettings
from cht_purge.domain.audit import BatchRecord, RunRecord
from cht_purge.domain.candidates import CandidateCursor, CandidateSlice
from cht_purge.domain.pace import Pace
from cht_purge.domain.run import CandidateSourceChangedError, PurgeRun, RunMode
from cht_purge.domain.schedule import Proceed, WaitUntil, WhenClosed, gate
from cht_purge.domain.stop import Stop, StopReason
from cht_purge.domain.verification import (
    CheckSlice,
    RepairStatus,
    VerificationBatch,
    VerificationPass,
    VerificationRun,
    VerificationScope,
    check_presence,
    repairs_of,
    resolve_sampling,
)

from .check_health import CheckHealth, HealthReport
from .execute_next_batch import ExecuteNextBatch
from .plan_run import PlanRun


@dataclass(frozen=True)
class VerificationReport:
    verification: VerificationPass | None
    run_id: str | None
    batches: tuple[VerificationBatch, ...]
    stop: Stop | None
    preflight: HealthReport | None
    resumed: bool = False
    already_complete: bool = False
    abandoned: tuple[str, ...] = ()
    repair_records: tuple[BatchRecord, ...] = ()


@dataclass
class _State:
    verification: VerificationPass
    run: VerificationRun
    batches: list[VerificationBatch] = field(default_factory=list)
    stop: Stop | None = None
    preflight: HealthReport | None = None
    repair_run: PurgeRun | None = None
    repair_record: RunRecord | None = None
    repair_records: list[BatchRecord] = field(default_factory=list)
    repair: RunMode | None = None
    healthy: bool = False
    sweeping: bool = False
    """Purging again the findings left open by earlier runs, before checking further."""
    sweep_after: CandidateCursor | None = None

    def halt(self, stop: Stop) -> None:
        if self.stop is None:
            self.stop = stop


@dataclass(frozen=True)
class _Hooks:
    max_batches: int | None
    when_closed: WhenClosed
    on_batch: Callable[[VerificationBatch], None] | None
    on_wait: Callable[[datetime], None] | None
    on_repair: Callable[[BatchRecord], None] | None
    deadline: datetime | None


class VerifyPurged:
    """Check that purged candidates of a scope are still absent, inside operating windows, with
    the health checks of a purge run. Holds the target, so it never runs beside a purge run.

    With a repair mode, reappeared documents go through the purge batch path right after the check
    that found them, under a purge run with the verification run's id: eligibility, index waits
    and stop conditions are those of any batch. Findings are recorded before any repair."""

    def __init__(
        self,
        source: VerificationSource,
        presence: DocumentPresence,
        log: VerificationLog,
        audit: AuditLog,
        check_health: CheckHealth,
        cluster: ClusterHealthProbe,
        application: ApplicationHealthProbe,
        clock: Clock,
        settings: PurgeSettings,
        verification: VerificationSettings,
        *,
        plan: PlanRun | None = None,
        execute_batch: ExecuteNextBatch | None = None,
        retries: RetryCounter | None = None,
    ) -> None:
        self._retries = retries
        self._plan = plan
        self._execute_batch = execute_batch
        self._source = source
        self._presence = presence
        self._log = log
        self._audit = audit
        self._check_health = check_health
        self._cluster = cluster
        self._application = application
        self._clock = clock
        self._settings = settings
        self._verification = verification

    def execute(
        self,
        scope: VerificationScope,
        *,
        new_pass: bool = False,
        max_batches: int | None = None,
        on_batch: Callable[[VerificationBatch], None] | None = None,
        when_closed: WhenClosed = WhenClosed.STOP,
        on_wait: Callable[[datetime], None] | None = None,
        repair: RunMode | None = None,
        on_repair: Callable[[BatchRecord], None] | None = None,
    ) -> VerificationReport:
        if max_batches is not None and max_batches < 1:
            raise ValueError("max_batches must be at least 1")
        if repair is not None and (self._plan is None or self._execute_batch is None):
            raise ValueError("repair needs the purge batch path")
        with self._audit.exclusive():
            abandoned = self._log.abandon_unfinished(self._clock.now())
            if repair is not None:
                abandoned += self._audit.abandon_unfinished(self._clock.now())
            latest = None if new_pass else self._log.latest_pass(scope.key)
            if latest is not None and latest.complete and repair is None:
                return VerificationReport(
                    latest, None, (), None, None, already_complete=True, abandoned=abandoned
                )
            resumed = latest is not None
            verification = latest if latest is not None else self._start_pass(scope)
            run = VerificationRun(
                run_id=self._new_id(),
                pass_id=verification.pass_id,
                target=self._settings.target.name,
                repair=repair,
                started_at=self._clock.now(),
            )
            self._log.start_run(run)
            state = _State(verification, run, repair=repair, sweeping=repair is not None)
            deadline = None
            if self._settings.max_run_seconds is not None:
                deadline = self._clock.now() + timedelta(seconds=self._settings.max_run_seconds)
            hooks = _Hooks(max_batches, when_closed, on_batch, on_wait, on_repair, deadline)
            try:
                self._loop(state, hooks)
            except AuditLogUnavailableError as error:
                state.halt(Stop(StopReason.RECORDS_UNAVAILABLE, str(error)))
            except KeyboardInterrupt:
                state.halt(Stop(StopReason.INTERRUPTED, "interrupted by the operator"))
                self._finish(state)
                raise
            self._finish(state)
            return VerificationReport(
                state.verification,
                run.run_id,
                tuple(state.batches),
                state.stop,
                state.preflight,
                resumed=resumed,
                abandoned=abandoned,
                repair_records=tuple(state.repair_records),
            )

    def _new_id(self) -> str:
        return f"{self._clock.now():%Y%m%dT%H%M%S%fZ}-{uuid.uuid4().hex[:8]}"

    def _start_pass(self, scope: VerificationScope) -> VerificationPass:
        pass_id = self._new_id()
        population = 0
        if scope.sample is not None and scope.sample.size is not None:
            population = self._source.purged_population(self._settings.target, scope.partitions)
        sampling = resolve_sampling(scope, population, VerificationPass.seed_for(pass_id))
        verification = VerificationPass(
            pass_id, self._settings.target.name, scope, sampling, self._clock.now()
        )
        self._log.start_pass(verification)
        return verification

    def _loop(self, state: _State, hooks: _Hooks) -> None:
        while state.stop is None:
            decision = self._admit(state, hooks)
            if decision is None:
                continue
            if state.sweeping:
                self._sweep_step(state, decision, hooks)
            else:
                self._check_step(state, decision, hooks)

    def _admit(self, state: _State, hooks: _Hooks) -> Proceed | None:
        """Whether a step may start now; ``None`` after a wait or a stop."""
        if not state.sweeping and state.verification.complete:
            state.halt(Stop(StopReason.CANDIDATES_EXHAUSTED, "the pass is complete"))
            return None
        if not state.sweeping and state.verification.sample_exhausted:
            self._complete(state, f"sample of {state.verification.checked} checked")
            return None
        settings = self._settings
        decision = gate(
            settings.schedule,
            settings.pace,
            self._clock.now(),
            hooks.deadline,
            when_closed=hooks.when_closed,
        )
        if isinstance(decision, Stop):
            state.halt(decision)
            return None
        if isinstance(decision, WaitUntil):
            if hooks.on_wait is not None:
                hooks.on_wait(decision.moment)
            sleep_until(self._clock, decision.moment)
            state.healthy = False
            return None
        return decision

    def _healthy(self, state: _State) -> bool:
        """A health check before the first step and after every wait."""
        if not state.healthy:
            state.preflight = self._check_health.execute()
            if not state.preflight.healthy:
                state.halt(state.preflight.stops[0])
                return False
            state.healthy = True
        return True

    def _sweep_step(self, state: _State, decision: Proceed, hooks: _Hooks) -> None:
        assert state.repair is not None
        page = self._open_page(state, decision.pace.batch_size.value)
        if page is None:
            state.sweeping = False
            return
        if not self._healthy(state):
            return
        self._repair(state, page, decision.pace, decision.window, hooks)
        if state.stop is None:
            self._clock.sleep(decision.pace.pause_seconds)

    def _check_step(self, state: _State, decision: Proceed, hooks: _Hooks) -> None:
        candidates = self._next(state)
        if candidates is None or not self._healthy(state):
            return
        batch = self._check(state, candidates, decision.pace.fetch_concurrency)
        if batch is None:
            return
        if state.repair is not None and batch.stop is None and batch.reappeared:
            by_id = {c.id: c for c in candidates.candidates}
            found = CheckSlice(
                tuple(by_id[f.candidate_id] for f in batch.reappeared), candidates.cursor
            )
            self._repair(state, found, decision.pace, decision.window, hooks)
        self._after(state, batch, hooks)

    def _after(self, state: _State, batch: VerificationBatch, hooks: _Hooks) -> None:
        if hooks.on_batch is not None:
            hooks.on_batch(batch)
        if batch.stop is not None:
            state.halt(batch.stop)
        elif state.stop is not None:
            return
        elif hooks.max_batches is not None and len(state.batches) >= hooks.max_batches:
            state.halt(Stop(StopReason.MAX_BATCHES_REACHED, f"{len(state.batches)} batch(es) done"))
        else:
            self._clock.sleep(self._verification.pause_seconds)

    def _next(self, state: _State) -> CheckSlice | None:
        verification = state.verification
        try:
            candidates = self._source.next_purged(
                self._settings.target,
                verification.scope,
                verification.sampling,
                verification.cursor,
                verification.remaining(self._verification.check_size),
            )
        except UnexpectedResponseError as error:
            state.halt(Stop(StopReason.UNEXPECTED_RESPONSE, str(error)))
            return None
        if candidates is None:
            self._complete(state, "every purged candidate of the scope checked")
        return candidates

    def _check(
        self, state: _State, candidates: CheckSlice, concurrency: int
    ) -> VerificationBatch | None:
        template = self._settings.document_id_template
        started_at = self._clock.now()
        started = self._clock.monotonic()
        try:
            ids = [template.render(c.id) for c in candidates.candidates]
            checked = self._presence.presence(ids, concurrency)
            findings = check_presence(
                candidates.candidates, template, checked.presence, self._clock.now()
            )
        except (UnexpectedResponseError, ValueError) as error:
            state.halt(Stop(StopReason.UNEXPECTED_RESPONSE, str(error)))
            return None
        seconds = self._clock.monotonic() - started
        health, stop = health_after(self._cluster, self._application, self._clock, self._settings)
        batch = VerificationBatch(
            pass_id=state.verification.pass_id,
            run_id=state.run.run_id,
            partition=candidates.partition,
            after=state.verification.cursor,
            cursor=candidates.cursor,
            findings=findings,
            started_at=started_at,
            finished_at=self._clock.now(),
            check_seconds=seconds,
            check_method=checked.method,
            health=health,
            stop=stop,
            retries=self._retries.drain() if self._retries is not None else (),
        )
        state.verification = state.verification.advance(findings, candidates.cursor, checked.method)
        self._log.record_batch(state.verification, batch)
        state.batches.append(batch)
        state.run = dataclasses.replace(
            state.run,
            checked=state.run.checked + len(findings),
            reappeared=state.run.reappeared + len(batch.reappeared),
        )
        return batch

    def _open_page(self, state: _State, limit: int) -> CheckSlice | None:
        """The next open findings of the pass, of one partition, as candidates to purge again."""
        target = self._settings.target
        while True:
            findings = self._log.open_findings(state.verification.pass_id, state.sweep_after, limit)
            if not findings:
                return None
            partition = findings[0].partition
            page = [f for f in findings if f.partition == partition]
            state.sweep_after = CandidateCursor(partition, page[-1].candidate_id)
            candidates = self._source.purged_candidates(target, [f.candidate_id for f in page])
            if candidates:
                return CheckSlice(tuple(candidates), state.sweep_after)

    def _repair(
        self,
        state: _State,
        candidates: CheckSlice,
        pace: Pace,
        window: str | None,
        hooks: _Hooks,
    ) -> None:
        assert self._execute_batch is not None
        assert state.repair is not None
        run = self._repair_run(state, state.repair)
        if run is None:
            return
        reappeared = candidates.candidates
        size = pace.batch_size.value
        template = self._settings.target.document_id_template
        for start in range(0, len(reappeared), size):
            chunk = tuple(reappeared[start : start + size])
            record = self._execute_batch.execute(
                run, CandidateSlice(chunk, candidates.cursor), pace, window
            )
            state.repair_records.append(record)
            if hooks.on_repair is not None:
                hooks.on_repair(record)
            repairs = repairs_of(record, template, self._clock.now())
            if repairs:
                state.verification = state.verification.apply_repairs(repairs)
                self._log.record_repairs(state.verification, repairs)
                repaired = sum(1 for r in repairs if r.status is RepairStatus.REPAIRED)
                state.run = dataclasses.replace(state.run, repaired=state.run.repaired + repaired)
            if record.stop is not None:
                state.halt(record.stop)
                return

    def _repair_run(self, state: _State, mode: RunMode) -> PurgeRun | None:
        """The purge run of this verification run, started on the first repair."""
        if state.repair_run is not None:
            return state.repair_run
        assert self._plan is not None
        try:
            run = self._plan.execute(mode, None, run_id=state.run.run_id)
        except CandidateSourceChangedError as error:
            state.halt(Stop(StopReason.CANDIDATE_SOURCE_CHANGED, str(error)))
            return None
        state.repair_run = run
        state.repair_record = RunRecord(
            run_id=run.run_id,
            target=run.target,
            mode=mode,
            max_batches=None,
            started_at=self._clock.now(),
            source_fingerprint=run.source_fingerprint,
        )
        self._audit.start_run(state.repair_record)
        return run

    def _complete(self, state: _State, detail: str) -> None:
        state.verification = state.verification.finish(self._clock.now())
        self._log.finish_pass(state.verification)
        state.halt(Stop(StopReason.CANDIDATES_EXHAUSTED, detail))

    def _finish(self, state: _State) -> None:
        """If the end cannot be recorded, the next verification run records it as abandoned."""
        now = self._clock.now()
        finished = dataclasses.replace(state.run, finished_at=now, stop=state.stop)
        with contextlib.suppress(AuditLogUnavailableError):
            self._log.finish_run(finished)
        if state.repair_record is not None and state.repair_run is not None:
            repair_finished = dataclasses.replace(
                state.repair_record,
                finished_at=now,
                stop=state.stop,
                batches=state.repair_run.batches_done,
            )
            with contextlib.suppress(AuditLogUnavailableError):
                self._audit.finish_run(repair_finished)
