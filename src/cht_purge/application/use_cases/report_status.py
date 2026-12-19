from __future__ import annotations

from dataclasses import dataclass

from cht_purge.application.ports import AuditLog, CandidateSource, Clock
from cht_purge.application.settings import PurgeSettings
from cht_purge.domain.progress import RATE_WINDOW_BATCHES, StatusSummary, summarize
from cht_purge.domain.schedule import WindowState


@dataclass(frozen=True)
class StatusReport:
    summary: StatusSummary
    source_matches_checkpoint: bool
    window: WindowState | None


class ReportStatus:
    def __init__(
        self, source: CandidateSource, audit: AuditLog, clock: Clock, settings: PurgeSettings
    ) -> None:
        self._source = source
        self._clock = clock
        self._audit = audit
        self._settings = settings

    def execute(self, *, alert_limit: int = 5) -> StatusReport:
        recorded = self._audit.recorded_fingerprint()
        schedule = self._settings.schedule
        summary = summarize(
            self._source.progress(self._settings.target),
            self._audit.latest_run_batches(RATE_WINDOW_BATCHES),
            alerts=self._audit.recent_alerts(alert_limit),
            last_run=self._audit.last_run(),
        )
        return StatusReport(
            summary=summary,
            source_matches_checkpoint=recorded in (None, self._source.fingerprint()),
            window=schedule.at(self._clock.now()) if schedule else None,
        )
