from __future__ import annotations

from dataclasses import dataclass, field

from cht_purge.domain.compaction import CompactionPolicy
from cht_purge.domain.eligibility import EligibilityPolicy
from cht_purge.domain.health import HealthThresholds
from cht_purge.domain.identifiers import DocumentIdTemplate
from cht_purge.domain.indexes import CatchUpPolicy, PollSchedule, WatchedIndex
from cht_purge.domain.pace import Pace
from cht_purge.domain.schedule import Schedule
from cht_purge.domain.targets import Target
from cht_purge.domain.verification import MAX_CHECK_SIZE


@dataclass(frozen=True)
class PurgeSettings:
    target: Target
    policy: EligibilityPolicy
    pace: Pace
    indexes: tuple[WatchedIndex, ...]
    catch_up: CatchUpPolicy
    polling: PollSchedule
    catch_up_timeout_seconds: float
    health: HealthThresholds
    schedule: Schedule | None = None
    max_run_seconds: float | None = None
    compaction: CompactionPolicy = field(default_factory=CompactionPolicy)

    def __post_init__(self) -> None:
        if self.catch_up_timeout_seconds <= 0:
            raise ValueError("catch_up_timeout_seconds must be positive")
        if self.max_run_seconds is not None and self.max_run_seconds <= 0:
            raise ValueError("max_run_seconds must be positive")
        if not self.indexes:
            raise ValueError("at least one index must be watched")

    @property
    def largest_batch_size(self) -> int:
        paces = (
            [self.pace, *(w.pace for w in self.schedule.windows)] if self.schedule else [self.pace]
        )
        return max(pace.batch_size.value for pace in paces)

    @property
    def database(self) -> str:
        return self.target.database

    @property
    def document_id_template(self) -> DocumentIdTemplate:
        return self.target.document_id_template


@dataclass(frozen=True)
class VerificationSettings:
    """Pace of verification passes: candidates checked per request, and the pause between."""

    check_size: int = 500
    pause_seconds: float = 2.0

    def __post_init__(self) -> None:
        if not 1 <= self.check_size <= MAX_CHECK_SIZE:
            raise ValueError(f"check_size must be between 1 and {MAX_CHECK_SIZE}")
        if self.pause_seconds < 0:
            raise ValueError("pause_seconds must not be negative")
