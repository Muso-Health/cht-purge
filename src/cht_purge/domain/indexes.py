"""Database and index state, index lag, and the catch-up policy."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum

from .identifiers import SequenceNumber


@dataclass(frozen=True)
class DatabaseInfo:
    doc_count: int
    doc_del_count: int
    update_seq: SequenceNumber
    purge_seq: SequenceNumber
    file_bytes: int | None = None
    active_bytes: int | None = None


class IndexKind(StrEnum):
    VIEW = "view"
    NOUVEAU = "nouveau"


@dataclass(frozen=True)
class WatchedIndex:
    """A view index (one per design document) or a named Nouveau index."""

    kind: IndexKind
    design_doc: str
    name: str | None = None

    def __post_init__(self) -> None:
        if not self.design_doc or self.design_doc.startswith("_design/"):
            raise ValueError(
                f"design document {self.design_doc!r} must be a bare name, without '_design/'"
            )
        if self.kind is IndexKind.NOUVEAU and not self.name:
            raise ValueError(f"Nouveau index on {self.design_doc!r} needs an index name")
        if self.kind is IndexKind.VIEW and self.name is not None:
            raise ValueError("view indexes are watched per design document, without a name")

    @classmethod
    def view(cls, design_doc: str) -> WatchedIndex:
        return cls(IndexKind.VIEW, design_doc)

    @classmethod
    def nouveau(cls, design_doc: str, name: str) -> WatchedIndex:
        return cls(IndexKind.NOUVEAU, design_doc, name)

    @property
    def label(self) -> str:
        suffix = f"/{self.name}" if self.name else ""
        return f"{self.kind}:{self.design_doc}{suffix}"


@dataclass(frozen=True)
class IndexState:
    """What an index reports about itself. Views report pending updates; Nouveau its update_seq."""

    index: WatchedIndex
    updates_pending: int | None
    update_seq: int | None
    purge_seq: int
    size_bytes: int | None = None
    updater_running: bool | None = None
    active_bytes: int | None = None
    compacting: bool | None = None
    """Whether the index is being compacted; ``None`` when it does not say (Nouveau)."""

    def __post_init__(self) -> None:
        if self.updates_pending is None and self.update_seq is None:
            raise ValueError(f"{self.index.label}: need updates_pending or update_seq")


@dataclass(frozen=True)
class IndexLag:
    index: WatchedIndex
    pending_changes: int
    purge_seq_behind: int
    compacting: bool = False


def lag_of(state: IndexState, database: DatabaseInfo) -> IndexLag:
    if state.updates_pending is not None:
        pending = state.updates_pending
    elif state.update_seq is not None:
        pending = database.update_seq.number - state.update_seq
    else:
        raise ValueError(f"{state.index.label}: need updates_pending or update_seq")
    return IndexLag(
        index=state.index,
        pending_changes=max(0, pending),
        purge_seq_behind=max(0, database.purge_seq.number - state.purge_seq),
        compacting=state.compacting is True,
    )


@dataclass(frozen=True)
class CatchUpPolicy:
    """When an index counts as caught up, and when its backlog signals a full rebuild."""

    tolerance: int
    compare_purge_seq: bool
    rebuild_threshold: int

    def __post_init__(self) -> None:
        if self.tolerance < 0:
            raise ValueError("catch-up tolerance must not be negative")
        if self.rebuild_threshold <= self.tolerance:
            raise ValueError("rebuild_threshold must be greater than the catch-up tolerance")

    def is_caught_up(self, lag: IndexLag) -> bool:
        if self.compare_purge_seq and lag.purge_seq_behind > 0:
            return False
        return lag.pending_changes <= self.tolerance

    def is_rebuild_alarm(self, lag: IndexLag) -> bool:
        return lag.pending_changes > self.rebuild_threshold


def laggards(lags: Iterable[IndexLag], policy: CatchUpPolicy) -> tuple[IndexLag, ...]:
    return tuple(lag for lag in lags if not policy.is_caught_up(lag))


MIN_POLL_SECONDS = 0.1


@dataclass(frozen=True)
class PollSchedule:
    """Waits between two observations of the indexes: ``first_seconds``, then ``factor`` times
    longer each time, never longer than ``max_seconds``. Short at first, so a wait ends soon
    after the indexes catch up; longer later, so a slow catch-up is not polled hard."""

    first_seconds: float = 0.5
    max_seconds: float = 5.0
    factor: float = 1.5

    def __post_init__(self) -> None:
        if self.first_seconds < MIN_POLL_SECONDS:
            raise ValueError(f"first_seconds must be at least {MIN_POLL_SECONDS}")
        if self.max_seconds < self.first_seconds:
            raise ValueError("max_seconds must not be shorter than first_seconds")
        if self.factor < 1:
            raise ValueError("factor must be at least 1")

    @classmethod
    def fixed(cls, seconds: float) -> PollSchedule:
        return cls(seconds, seconds, 1.0)

    def delay(self, polls_done: int) -> float:
        return min(self.first_seconds * self.factor**polls_done, self.max_seconds)


class ForcedUpdateResult(StrEnum):
    UPDATED = "updated"
    """The server answered that the index is up to date with the request; only the next
    observation says whether it has caught up."""
    TIMED_OUT = "timed_out"
    FAILED = "failed"


@dataclass(frozen=True)
class ForcedUpdate:
    """What came of asking the server to update one index now."""

    index: WatchedIndex
    result: ForcedUpdateResult
    seconds: float
    detail: str = ""
    refused: bool = False
    """The server will not do it for this index, so asking again is useless."""


MAX_FORCED_FAILURES_IN_A_ROW = 3
MAX_FORCED_CONCURRENCY = 16


class ForcedUpdateHistory:
    """The forced updates of one run, and what they rule out for the rest of it."""

    def __init__(self) -> None:
        self.attempts = 0
        self.timeouts = 0
        self.disabled = False
        """Too many failures in a row: no index is forced again in this run."""
        self._failures_in_a_row = 0
        self._refused: dict[WatchedIndex, None] = {}

    @property
    def refused(self) -> tuple[WatchedIndex, ...]:
        return tuple(self._refused)

    def record(self, updates: Iterable[ForcedUpdate]) -> None:
        for update in updates:
            self.attempts += 1
            self.timeouts += update.result is ForcedUpdateResult.TIMED_OUT
            if update.result is ForcedUpdateResult.UPDATED:
                self._failures_in_a_row = 0
            elif update.refused:
                self._refused[update.index] = None
            else:
                self._failures_in_a_row += 1
                if self._failures_in_a_row >= MAX_FORCED_FAILURES_IN_A_ROW:
                    self.disabled = True


@dataclass(frozen=True)
class ForcedUpdateTotals:
    """The forced updates of a whole run."""

    enabled: bool = False
    batches: int = 0
    """Batches with at least one."""
    attempts: int = 0
    timeouts: int = 0
    disabled: bool = False
    refused: tuple[WatchedIndex, ...] = ()


@dataclass(frozen=True)
class ForcedUpdatePolicy:
    """Which lagging indexes to update by request instead of waiting for the server to do it."""

    enabled: bool = False
    after_seconds: float = 5.0
    concurrency: int = 2
    timeout_seconds: float = 20.0
    max_attempts: int = 5
    """Per index and wait."""
    max_pending_changes: int = 5000

    def __post_init__(self) -> None:
        if self.after_seconds < 0:
            raise ValueError("after_seconds must not be negative")
        if not 1 <= self.concurrency <= MAX_FORCED_CONCURRENCY:
            raise ValueError(f"concurrency must be between 1 and {MAX_FORCED_CONCURRENCY}")
        if self.timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if self.max_pending_changes < 1:
            raise ValueError("max_pending_changes must be at least 1")

    def choose(
        self,
        behind: Iterable[IndexLag],
        waited_seconds: float,
        attempts: Mapping[WatchedIndex, int],
        history: ForcedUpdateHistory,
    ) -> tuple[WatchedIndex, ...]:
        """The indexes to force now, the most behind first; ``attempts`` are those of this
        wait."""
        if not self.enabled or history.disabled or waited_seconds < self.after_seconds:
            return ()
        eligible = [
            lag
            for lag in behind
            if not lag.compacting
            and lag.pending_changes <= self.max_pending_changes
            and attempts.get(lag.index, 0) < self.max_attempts
            and lag.index not in history.refused
        ]
        eligible.sort(key=lambda lag: lag.pending_changes + lag.purge_seq_behind, reverse=True)
        return tuple(lag.index for lag in eligible[: self.concurrency])
