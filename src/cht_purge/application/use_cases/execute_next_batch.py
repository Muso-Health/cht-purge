from __future__ import annotations

from dataclasses import dataclass, field

from cht_purge.application.monitoring import take_snapshot, wait_for_indexes
from cht_purge.application.ports import (
    ApplicationHealthProbe,
    AuditLog,
    CandidateSource,
    Clock,
    ClusterHealthProbe,
    DocumentStore,
    IndexMonitor,
    UnexpectedResponseError,
)
from cht_purge.application.settings import PurgeSettings
from cht_purge.domain.audit import BatchRecord, IndexCatchUp, PurgeOutcome
from cht_purge.domain.batch import Discarded, PurgeStatus, select_for_purge, verify_purge
from cht_purge.domain.health import HealthSnapshot, assess_health
from cht_purge.domain.identifiers import CandidateId, DocumentId, is_reserved
from cht_purge.domain.indexes import DatabaseInfo
from cht_purge.domain.run import BatchPosition, PurgeRun, RunMode
from cht_purge.domain.stop import Stop, StopReason


@dataclass
class _Progress:
    """What one batch has learnt so far; becomes the audit record."""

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


class ExecuteNextBatch:
    """Run one batch at the run's next position and append its audit record."""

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
    ) -> None:
        self._source = source
        self._store = store
        self._monitor = monitor
        self._cluster = cluster
        self._application = application
        self._audit = audit
        self._clock = clock
        self._settings = settings

    def execute(self, run: PurgeRun) -> BatchRecord:
        position = run.next_position()
        if position is None:
            raise ValueError("the run has no next batch")
        started_at = self._clock.now()
        progress = _Progress()
        try:
            self._process(run.mode, position, progress)
        except UnexpectedResponseError as error:
            progress.stop = progress.stop or Stop(StopReason.UNEXPECTED_RESPONSE, str(error))
        self._observe_health(progress)
        record = run.record(
            BatchRecord(
                run_id=run.run_id,
                mode=run.mode,
                partition=position.partition,
                batch_number=position.batch_number,
                offset=position.offset,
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
            )
        )
        self._audit.append(record)
        return record

    def _process(self, mode: RunMode, position: BatchPosition, progress: _Progress) -> None:
        candidates = self._source.candidates(position.partition, position.offset, position.limit)
        progress.requested = candidates
        if len(candidates) != position.limit:
            raise UnexpectedResponseError(
                f"candidate source returned {len(candidates)} ids for partition "
                f"{position.partition!r} at offset {position.offset}, expected {position.limit}"
            )
        progress.database_before = self._store.database_info()

        ready = wait_for_indexes(self._store, self._monitor, self._clock, self._settings)
        progress.catch_up = ready.catch_up
        if ready.stop is not None:
            progress.stop = ready.stop
            return

        template = self._settings.document_id_template
        rendered = (template.render(c) for c in candidates)
        document_ids = list(dict.fromkeys(d for d in rendered if not is_reserved(d)))
        fetched = self._store.fetch(document_ids)
        selection = select_for_purge(candidates, template, fetched, self._settings.policy)
        progress.discarded = selection.discarded
        request = selection.purge_request()

        if mode is RunMode.DRY_RUN:
            progress.purge = PurgeOutcome(
                PurgeStatus.SKIPPED_DRY_RUN, None, None, f"{len(request)} document(s) eligible"
            )
            progress.consumed = len(candidates)
            return
        if not request:
            progress.purge = PurgeOutcome(PurgeStatus.NOTHING_TO_PURGE, None, None, "")
            progress.consumed = len(candidates)
            return

        sent = self._clock.monotonic()
        try:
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
        if verification.not_purged:
            progress.stop = Stop(
                StopReason.PARTIAL_PURGE,
                f"not purged: {', '.join(verification.not_purged)}",
            )
            return
        progress.consumed = len(candidates)

        progress.database_after = self._store.database_info()
        caught_up = wait_for_indexes(self._store, self._monitor, self._clock, self._settings)
        progress.catch_up = caught_up.catch_up
        progress.stop = caught_up.stop

    def _observe_health(self, progress: _Progress) -> None:
        try:
            progress.health = take_snapshot(self._cluster, self._application, self._clock)
        except UnexpectedResponseError as error:
            progress.stop = progress.stop or Stop(StopReason.UNEXPECTED_RESPONSE, str(error))
            return
        stops = assess_health(progress.health, self._settings.health, self._settings.database)
        if stops and progress.stop is None:
            progress.stop = Stop(stops[0].reason, "; ".join(stop.detail for stop in stops))
