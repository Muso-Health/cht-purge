"""Database and index state, index lag, and the catch-up policy."""

from __future__ import annotations

from collections.abc import Iterable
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

    def __post_init__(self) -> None:
        if self.updates_pending is None and self.update_seq is None:
            raise ValueError(f"{self.index.label}: need updates_pending or update_seq")


@dataclass(frozen=True)
class IndexLag:
    index: WatchedIndex
    pending_changes: int
    purge_seq_behind: int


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
