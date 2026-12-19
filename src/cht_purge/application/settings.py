from __future__ import annotations

from dataclasses import dataclass

from cht_purge.domain.batch import BatchSize
from cht_purge.domain.eligibility import EligibilityPolicy
from cht_purge.domain.health import HealthThresholds
from cht_purge.domain.identifiers import DocumentIdTemplate
from cht_purge.domain.indexes import CatchUpPolicy, WatchedIndex


@dataclass(frozen=True)
class PurgeSettings:
    database: str
    document_id_template: DocumentIdTemplate
    policy: EligibilityPolicy
    batch_size: BatchSize
    pause_seconds: float
    indexes: tuple[WatchedIndex, ...]
    catch_up: CatchUpPolicy
    poll_interval_seconds: float
    catch_up_timeout_seconds: float
    health: HealthThresholds

    def __post_init__(self) -> None:
        if self.pause_seconds < 0:
            raise ValueError("pause_seconds must not be negative")
        if self.poll_interval_seconds <= 0:
            raise ValueError("poll_interval_seconds must be positive")
        if self.catch_up_timeout_seconds <= 0:
            raise ValueError("catch_up_timeout_seconds must be positive")
        if not self.indexes:
            raise ValueError("at least one index must be watched")
