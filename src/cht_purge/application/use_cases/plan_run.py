from __future__ import annotations

from dataclasses import dataclass

from cht_purge.application.ports import AuditLog, CandidateSource, Clock
from cht_purge.application.settings import PurgeSettings
from cht_purge.domain.identifiers import CandidateId, DocumentId
from cht_purge.domain.run import BatchPosition, Checkpoint, PurgeRun, RunMode


@dataclass(frozen=True)
class Preview:
    position: BatchPosition | None
    candidates: tuple[CandidateId, ...]
    document_ids: tuple[DocumentId, ...]


class PlanRun:
    """Start a run from the recorded checkpoint, refusing a changed candidate source."""

    def __init__(
        self, source: CandidateSource, audit: AuditLog, clock: Clock, settings: PurgeSettings
    ) -> None:
        self._source = source
        self._audit = audit
        self._clock = clock
        self._settings = settings

    def execute(self, mode: RunMode, max_batches: int) -> PurgeRun:
        return PurgeRun.start(
            run_id=self._clock.now().strftime("%Y%m%dT%H%M%S%fZ"),
            mode=mode,
            max_batches=max_batches,
            batch_size=self._settings.batch_size,
            partitions=self._source.partitions(),
            checkpoint=Checkpoint.from_records(self._audit.records()),
            source_fingerprint=self._source.fingerprint(),
        )

    def preview(self) -> Preview:
        position = self.execute(RunMode.DRY_RUN, max_batches=1).next_position()
        if position is None:
            return Preview(None, (), ())
        candidates = self._source.candidates(position.partition, position.offset, position.limit)
        template = self._settings.document_id_template
        return Preview(position, candidates, tuple(template.render(c) for c in candidates))
