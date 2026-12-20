from __future__ import annotations

import uuid
from dataclasses import dataclass

from cht_purge.application.ports import AuditLog, CandidateSource, Clock
from cht_purge.application.settings import PurgeSettings
from cht_purge.domain.candidates import CandidateSlice, PartitionLimit
from cht_purge.domain.identifiers import DocumentId
from cht_purge.domain.run import PurgeRun, RunMode


@dataclass(frozen=True)
class Preview:
    """``beyond_limit``: the partition of the next pending candidate when it lies beyond the
    partition limit, so no batch would start."""

    batch_number: int
    candidates: CandidateSlice | None
    document_ids: tuple[DocumentId, ...]
    beyond_limit: str | None = None


class PlanRun:
    """Start a run after the last recorded batch, refusing a changed candidate source."""

    def __init__(
        self, source: CandidateSource, audit: AuditLog, clock: Clock, settings: PurgeSettings
    ) -> None:
        self._source = source
        self._audit = audit
        self._clock = clock
        self._settings = settings

    def execute(
        self, mode: RunMode, max_batches: int | None, *, run_id: str | None = None
    ) -> PurgeRun:
        return PurgeRun.start(
            run_id=run_id or f"{self._clock.now():%Y%m%dT%H%M%S%fZ}-{uuid.uuid4().hex[:8]}",
            target=self._settings.target.name,
            mode=mode,
            max_batches=max_batches,
            last_batch_number=self._audit.last_batch_number(),
            recorded_fingerprint=self._audit.recorded_fingerprint(),
            source_fingerprint=self._source.fingerprint(),
        )

    def preview(self, up_to: PartitionLimit | None = None) -> Preview:
        run = self.execute(RunMode.DRY_RUN, max_batches=1)
        target = self._settings.target
        candidates = self._source.next_pending(target, None, self._settings.pace.batch_size.value)
        if candidates is None:
            return Preview(run.next_batch_number, None, ())
        if up_to is not None and not up_to.admits(candidates.partition):
            return Preview(run.next_batch_number, None, (), candidates.partition)
        template = target.document_id_template
        return Preview(
            run.next_batch_number,
            candidates,
            tuple(template.render(c) for c in candidates.ids),
        )
