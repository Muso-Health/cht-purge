from __future__ import annotations

from dataclasses import dataclass

from cht_purge.domain.eligibility import EligibilityPolicy
from cht_purge.domain.health import HealthThresholds
from cht_purge.domain.identifiers import DocumentIdTemplate
from cht_purge.domain.indexes import CatchUpPolicy, WatchedIndex
from cht_purge.domain.pace import Pace
from cht_purge.domain.schedule import Schedule
from cht_purge.domain.targets import Target


@dataclass(frozen=True)
class PurgeSettings:
    target: Target
    policy: EligibilityPolicy
    pace: Pace
    indexes: tuple[WatchedIndex, ...]
    catch_up: CatchUpPolicy
    poll_interval_seconds: float
    catch_up_timeout_seconds: float
    health: HealthThresholds
    schedule: Schedule | None = None
    max_run_seconds: float | None = None

    def __post_init__(self) -> None:
        if self.poll_interval_seconds <= 0:
            raise ValueError("poll_interval_seconds must be positive")
        if self.catch_up_timeout_seconds <= 0:
            raise ValueError("catch_up_timeout_seconds must be positive")
        if self.max_run_seconds is not None and self.max_run_seconds <= 0:
            raise ValueError("max_run_seconds must be positive")
        if not self.indexes:
            raise ValueError("at least one index must be watched")

    @property
    def database(self) -> str:
        return self.target.database

    @property
    def document_id_template(self) -> DocumentIdTemplate:
        return self.target.document_id_template
