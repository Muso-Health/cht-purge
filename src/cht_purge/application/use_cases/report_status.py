from __future__ import annotations

from dataclasses import dataclass

from cht_purge.application.ports import AuditLog, CandidateSource
from cht_purge.domain.progress import StatusSummary, summarize
from cht_purge.domain.run import Checkpoint


@dataclass(frozen=True)
class StatusReport:
    summary: StatusSummary
    source_matches_checkpoint: bool
    batches_recorded: int


class ReportStatus:
    def __init__(self, source: CandidateSource, audit: AuditLog) -> None:
        self._source = source
        self._audit = audit

    def execute(self, *, alert_limit: int = 5) -> StatusReport:
        records = self._audit.records()
        recorded = Checkpoint.from_records(records).source_fingerprint
        return StatusReport(
            summary=summarize(self._source.partitions(), records, alert_limit=alert_limit),
            source_matches_checkpoint=recorded in (None, self._source.fingerprint()),
            batches_recorded=len(records),
        )
