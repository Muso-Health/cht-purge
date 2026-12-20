"""Why a run stops. Reasons that are not normal ends are alerts."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class StopReason(StrEnum):
    MAX_BATCHES_REACHED = "max_batches_reached"
    CANDIDATES_EXHAUSTED = "candidates_exhausted"
    WINDOW_CLOSED = "window_closed"
    MAX_DURATION_REACHED = "max_duration_reached"
    INTERRUPTED = "interrupted"
    PARTITION_LIMIT_REACHED = "partition_limit_reached"
    COMPACTION_WAIT_EXCEEDED = "compaction_wait_exceeded"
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
    BATCH_SIZE_OVER_SERVER_LIMIT = "batch_size_over_server_limit"
    RECORDS_UNAVAILABLE = "records_unavailable"
    ABANDONED = "abandoned"

    @property
    def is_alert(self) -> bool:
        return self not in _NORMAL


@dataclass(frozen=True)
class Stop:
    reason: StopReason
    detail: str


def abandoned() -> Stop:
    return Stop(
        StopReason.ABANDONED,
        "the run ended without recording its end (process stopped or database connection lost)",
    )


_NORMAL = frozenset(
    {
        StopReason.MAX_BATCHES_REACHED,
        StopReason.CANDIDATES_EXHAUSTED,
        StopReason.WINDOW_CLOSED,
        StopReason.MAX_DURATION_REACHED,
        StopReason.INTERRUPTED,
        StopReason.PARTITION_LIMIT_REACHED,
        StopReason.COMPACTION_WAIT_EXCEEDED,
    }
)


class RunEnd(StrEnum):
    """How a run ended, for whoever started it: nothing left, a routine stop, or an alarm."""

    FINISHED = "finished"
    STOPPED = "stopped"
    ALARM = "alarm"


def run_end(stop: Stop | None) -> RunEnd:
    if stop is None:
        return RunEnd.STOPPED
    if stop.reason.is_alert:
        return RunEnd.ALARM
    if stop.reason is StopReason.CANDIDATES_EXHAUSTED:
        return RunEnd.FINISHED
    return RunEnd.STOPPED
