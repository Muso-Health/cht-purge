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
    UnexpectedResponseError,
    VerificationLog,
    VerificationSource,
)
from cht_purge.application.settings import PurgeSettings, VerificationSettings
from cht_purge.domain.audit import BatchRecord
from cht_purge.domain.schedule import WaitUntil, WhenClosed, gate
from cht_purge.domain.stop import Stop, StopReason
from cht_purge.domain.verification import (
    CheckSlice,
    VerificationBatch,
    VerificationPass,
    VerificationRun,
    VerificationScope,
    check_presence,
    resolve_sampling,
)

from .check_health import CheckHealth, HealthReport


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

    def halt(self, stop: Stop) -> None:
        if self.stop is None:
            self.stop = stop


@dataclass(frozen=True)
class _Hooks:
    max_batches: int | None
    when_closed: WhenClosed
    on_batch: Callable[[VerificationBatch], None] | None
    on_wait: Callable[[datetime], None] | None


class VerifyPurged:
    """Check that purged candidates of a scope are still absent, inside operating windows, with
    the health checks of a purge run. Holds the target, so it never runs beside a purge run."""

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
    ) -> None:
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
    ) -> VerificationReport:
        if max_batches is not None and max_batches < 1:
            raise ValueError("max_batches must be at least 1")
        with self._audit.exclusive():
            abandoned = self._log.abandon_unfinished(self._clock.now())
            latest = self._log.latest_pass(scope.key)
            if latest is not None and latest.complete and not new_pass:
                return VerificationReport(
                    latest, None, (), None, None, already_complete=True, abandoned=abandoned
                )
            resumed = latest is not None and not latest.complete and not new_pass
            verification = latest if resumed and latest else self._start_pass(scope)
            run = VerificationRun(
                run_id=self._new_id(),
                pass_id=verification.pass_id,
                target=self._settings.target.name,
                repair=None,
                started_at=self._clock.now(),
            )
            self._log.start_run(run)
            state = _State(verification, run)
            try:
                self._loop(state, _Hooks(max_batches, when_closed, on_batch, on_wait))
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
        settings = self._settings
        deadline = None
        if settings.max_run_seconds is not None:
            deadline = self._clock.now() + timedelta(seconds=settings.max_run_seconds)
        healthy_since_wait = False
        while state.stop is None:
            if state.verification.sample_exhausted:
                self._complete(state, f"sample of {state.verification.checked} checked")
                break
            decision = gate(
                settings.schedule,
                settings.pace,
                self._clock.now(),
                deadline,
                when_closed=hooks.when_closed,
            )
            if isinstance(decision, Stop):
                state.halt(decision)
                break
            if isinstance(decision, WaitUntil):
                if hooks.on_wait is not None:
                    hooks.on_wait(decision.moment)
                sleep_until(self._clock, decision.moment)
                healthy_since_wait = False
                continue
            candidates = self._next(state)
            if candidates is None:
                break
            if not healthy_since_wait:
                state.preflight = self._check_health.execute()
                if not state.preflight.healthy:
                    state.halt(state.preflight.stops[0])
                    break
                healthy_since_wait = True
            batch = self._check(state, candidates, decision.pace.fetch_concurrency)
            if batch is None:
                break
            self._after(state, batch, hooks)

    def _after(self, state: _State, batch: VerificationBatch, hooks: _Hooks) -> None:
        if hooks.on_batch is not None:
            hooks.on_batch(batch)
        if batch.stop is not None:
            state.halt(batch.stop)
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

    def _complete(self, state: _State, detail: str) -> None:
        state.verification = state.verification.finish(self._clock.now())
        self._log.finish_pass(state.verification)
        state.halt(Stop(StopReason.CANDIDATES_EXHAUSTED, detail))

    def _finish(self, state: _State) -> None:
        """If the end cannot be recorded, the next verification run records it as abandoned."""
        finished = dataclasses.replace(state.run, finished_at=self._clock.now(), stop=state.stop)
        with contextlib.suppress(AuditLogUnavailableError):
            self._log.finish_run(finished)
