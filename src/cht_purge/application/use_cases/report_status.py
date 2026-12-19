from __future__ import annotations

from dataclasses import dataclass

from cht_purge.application.ports import AuditLog, CandidateSource, Clock, VerificationLog
from cht_purge.application.settings import PurgeSettings
from cht_purge.domain.progress import RATE_WINDOW_BATCHES, StatusSummary, summarize
from cht_purge.domain.schedule import WindowState
from cht_purge.domain.verification import VerificationPass


@dataclass(frozen=True)
class StatusReport:
    summary: StatusSummary
    source_matches_checkpoint: bool
    window: WindowState | None
    last_verification: VerificationPass | None = None
    verification_kept: bool = False


class ReportStatus:
    def __init__(
        self,
        source: CandidateSource,
        audit: AuditLog,
        clock: Clock,
        settings: PurgeSettings,
        verification: VerificationLog | None = None,
    ) -> None:
        self._verification = verification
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
            last_verification=self._verification.last_pass() if self._verification else None,
            verification_kept=self._verification is not None,
        )
