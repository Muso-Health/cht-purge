from __future__ import annotations

from dataclasses import dataclass

from cht_purge.application.ports import AuditLog, CandidateSource
from cht_purge.application.settings import PurgeSettings
from cht_purge.domain.progress import StatusSummary, summarize


@dataclass(frozen=True)
class StatusReport:
    summary: StatusSummary
    source_matches_checkpoint: bool


class ReportStatus:
    def __init__(self, source: CandidateSource, audit: AuditLog, settings: PurgeSettings) -> None:
        self._source = source
        self._audit = audit
        self._settings = settings

    def execute(self, *, alert_limit: int = 5) -> StatusReport:
        recorded = self._audit.recorded_fingerprint()
        summary = summarize(
            self._source.progress(self._settings.target),
            self._audit.latest_run_batches(),
            alerts=self._audit.recent_alerts(alert_limit),
            last_run=self._audit.last_run(),
        )
        return StatusReport(
            summary=summary,
            source_matches_checkpoint=recorded in (None, self._source.fingerprint()),
        )
