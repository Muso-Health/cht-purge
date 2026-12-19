"""Why a run stops. Every reason except the two normal ones is an alert."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class StopReason(StrEnum):
    MAX_BATCHES_REACHED = "max_batches_reached"
    CANDIDATES_EXHAUSTED = "candidates_exhausted"
    PURGE_FAILED = "purge_failed"
    PARTIAL_PURGE = "partial_purge"
    INDEX_CATCH_UP_TIMEOUT = "index_catch_up_timeout"
    INDEX_REBUILD_ALARM = "index_rebuild_alarm"
    APPLICATION_SLOW = "application_slow"
    APPLICATION_ERROR_RATE = "application_error_rate"
    SENTINEL_BACKLOG = "sentinel_backlog"
    NODE_MISSING = "node_missing"
    UNEXPECTED_RESPONSE = "unexpected_response"
    CANDIDATE_SOURCE_CHANGED = "candidate_source_changed"

    @property
    def is_alert(self) -> bool:
        return self not in {StopReason.MAX_BATCHES_REACHED, StopReason.CANDIDATES_EXHAUSTED}


@dataclass(frozen=True)
class Stop:
    reason: StopReason
    detail: str
