from __future__ import annotations

from dataclasses import dataclass, field

from cht_purge.application.monitoring import health_after, wait_for_indexes
from cht_purge.application.ports import (
    ApplicationHealthProbe,
    AuditLog,
    CandidateSource,
    Clock,
    ClusterHealthProbe,
    DocumentStore,
    IndexMonitor,
    RetryCounter,
    UnexpectedResponseError,
)
from cht_purge.application.settings import PurgeSettings
from cht_purge.application.timing import PhaseTimer
from cht_purge.domain.audit import BatchRecord, IndexCatchUp, PurgeOutcome
from cht_purge.domain.batch import Discarded, PurgeStatus, select_for_purge, verify_purge
from cht_purge.domain.candidates import CandidateSlice
from cht_purge.domain.health import HealthSnapshot
from cht_purge.domain.identifiers import CandidateId, DocumentId, is_reserved
from cht_purge.domain.indexes import DatabaseInfo
from cht_purge.domain.outcomes import outcomes_for
from cht_purge.domain.pace import Pace
from cht_purge.domain.run import PurgeRun, RunMode
from cht_purge.domain.stop import Stop, StopReason
from cht_purge.domain.targets import blocked_candidates, prerequisite_skipped
from cht_purge.domain.timing import Phase


@dataclass
class _Progress:
    """What one batch has learnt so far; becomes the audit record."""

    timer: PhaseTimer

    requested: tuple[CandidateId, ...] = ()
    purged: tuple[DocumentId, ...] = ()
    discarded: tuple[Discarded, ...] = ()
    purge: PurgeOutcome = field(
        default_factory=lambda: PurgeOutcome(PurgeStatus.NOT_ATTEMPTED, None, None, "")
    )
    database_before: DatabaseInfo | None = None
    database_after: DatabaseInfo | None = None
    catch_up: tuple[IndexCatchUp, ...] = ()
    health: HealthSnapshot | None = None
    stop: Stop | None = None
    consumed: int = 0
    fetch_seconds: float | None = None


class ExecuteNextBatch:
    """Run one batch on the given candidates, record their outcomes, append the batch record."""

    def __init__(
        self,
        source: CandidateSource,
        store: DocumentStore,
        monitor: IndexMonitor,
        cluster: ClusterHealthProbe,
        application: ApplicationHealthProbe,
        audit: AuditLog,
        clock: Clock,
        settings: PurgeSettings,
        *,
        retries: RetryCounter | None = None,
    ) -> None:
        self._retries = retries
        self._source = source
        self._store = store
        self._monitor = monitor
        self._cluster = cluster
        self._application = application
        self._audit = audit
        self._clock = clock
        self._settings = settings

    def execute(
        self,
        run: PurgeRun,
        candidates: CandidateSlice,
        pace: Pace,
        window: str | None = None,
    ) -> BatchRecord:
        if len(candidates.candidates) > pace.batch_size.value:
            raise ValueError("the slice is larger than the batch size")
        number = run.begin(candidates)
        started_at = self._clock.now()
        progress = _Progress(PhaseTimer(self._clock), requested=candidates.ids)
        try:
            self._process(run, number, candidates, pace, progress)
        except UnexpectedResponseError as error:
            progress.stop = progress.stop or Stop(StopReason.UNEXPECTED_RESPONSE, str(error))
        with progress.timer.measure(Phase.HEALTH):
            self._observe_health(progress)
        duration = progress.timer.elapsed
        record = run.record(
            BatchRecord(
                run_id=run.run_id,
                mode=run.mode,
                partition=candidates.partition,
                batch_number=number,
                offset=candidates.offset,
                consumed=progress.consumed,
                started_at=started_at,
                finished_at=self._clock.now(),
                source_fingerprint=run.source_fingerprint,
                requested=progress.requested,
                purged=progress.purged,
                discarded=progress.discarded,
                purge=progress.purge,
                database_before=progress.database_before,
                database_after=progress.database_after,
                catch_up=progress.catch_up,
                health=progress.health,
                stop=progress.stop,
                window=window,
                fetch_seconds=progress.fetch_seconds,
                retries=self._retries.drain() if self._retries is not None else (),
                duration_seconds=duration,
                phases=progress.timer.times,
            )
        )
        self._audit.append(record)
        return record

    def _process(
        self,
        run: PurgeRun,
        number: int,
        candidates: CandidateSlice,
        pace: Pace,
        progress: _Progress,
    ) -> None:
        target = self._settings.target
        ids = candidates.ids
        timer = progress.timer
        with timer.measure(Phase.CATCH_UP):
            progress.database_before = self._store.database_info()
            ready = wait_for_indexes(self._store, self._monitor, self._clock, self._settings)
        progress.catch_up = ready.catch_up
        if ready.stop is not None:
            progress.stop = ready.stop
            return

        template = target.document_id_template
        blocked = blocked_candidates(target, candidates.candidates)
        settled = prerequisite_skipped(target, candidates.candidates)
        rendered = (template.render(c) for c in ids if c not in blocked | settled)
        document_ids = list(dict.fromkeys(d for d in rendered if not is_reserved(d)))
        fetch_started = self._clock.monotonic()
        with timer.measure(Phase.FETCH):
            fetched = self._store.fetch(document_ids, pace.fetch_concurrency)
        progress.fetch_seconds = self._clock.monotonic() - fetch_started
        selection = select_for_purge(
            ids,
            template,
            fetched,
            self._settings.policy,
            blocked,
            skipped_by=target.requires,
            prerequisite_skipped=settled,
        )
        progress.discarded = selection.discarded
        request = selection.purge_request()

        if run.mode is RunMode.DRY_RUN:
            progress.purge = PurgeOutcome(
                PurgeStatus.SKIPPED_DRY_RUN, None, None, f"{len(request)} document(s) eligible"
            )
            progress.consumed = len(ids)
            return
        if not request:
            with timer.measure(Phase.STATE):
                self._record_outcomes(run, number, ids, (), selection.discarded)
            progress.purge = PurgeOutcome(PurgeStatus.NOTHING_TO_PURGE, None, None, "")
            progress.consumed = len(ids)
            return

        sent = self._clock.monotonic()
        try:
            with timer.measure(Phase.PURGE):
                response = self._store.purge(request)
        except UnexpectedResponseError as error:
            latency = (self._clock.monotonic() - sent) * 1000
            progress.purge = PurgeOutcome(PurgeStatus.FAILED, None, latency, str(error))
            progress.stop = Stop(StopReason.PURGE_FAILED, str(error))
            return
        verification = verify_purge(request, response.purged)
        progress.purged = verification.purged
        progress.purge = PurgeOutcome(
            verification.status, response.http_status, response.latency_ms, ""
        )
        with timer.measure(Phase.STATE):
            self._record_outcomes(run, number, ids, verification.purged, selection.discarded)
        if verification.not_purged:
            progress.stop = Stop(
                StopReason.PARTIAL_PURGE,
                f"not purged: {', '.join(verification.not_purged)}",
            )
            return
        progress.consumed = len(ids)

        with timer.measure(Phase.CATCH_UP):
            progress.database_after = self._store.database_info()
            caught_up = wait_for_indexes(self._store, self._monitor, self._clock, self._settings)
        progress.catch_up = caught_up.catch_up
        progress.stop = caught_up.stop

    def _record_outcomes(
        self,
        run: PurgeRun,
        number: int,
        requested: tuple[CandidateId, ...],
        purged: tuple[DocumentId, ...],
        discarded: tuple[Discarded, ...],
    ) -> None:
        outcomes = outcomes_for(
            target=self._settings.target,
            requested=requested,
            purged=purged,
            discarded=discarded,
            run_id=run.run_id,
            batch_number=number,
            at=self._clock.now(),
        )
        if outcomes:
            self._source.record_outcomes(self._settings.target, outcomes)

    def _observe_health(self, progress: _Progress) -> None:
        progress.health, stop = health_after(
            self._cluster, self._application, self._clock, self._settings
        )
        progress.stop = progress.stop or stop
