"""Candidates as handed out by a candidate source, one partition at a time."""

from __future__ import annotations

from dataclasses import dataclass

from .batch import MAX_BATCH_SIZE
from .identifiers import CandidateId
from .outcome_status import OutcomeStatus


@dataclass(frozen=True)
class Candidate:
    """``prerequisite`` is the outcome of the required target, when the target has one."""

    id: CandidateId
    partition: str
    form: str | None = None
    prerequisite: OutcomeStatus | None = None


@dataclass(frozen=True)
class CandidateCursor:
    """Opaque position of a candidate source, just after the last candidate handed out."""

    partition: str
    position: str


@dataclass(frozen=True)
class CandidateSlice:
    candidates: tuple[Candidate, ...]
    cursor: CandidateCursor
    offset: int | None = None

    def __post_init__(self) -> None:
        if not 1 <= len(self.candidates) <= MAX_BATCH_SIZE:
            raise ValueError(f"a slice holds between 1 and {MAX_BATCH_SIZE} candidates")
        if len({c.partition for c in self.candidates}) != 1:
            raise ValueError("a slice holds candidates of one partition only")

    @property
    def partition(self) -> str:
        return self.candidates[0].partition

    @property
    def ids(self) -> tuple[CandidateId, ...]:
        return tuple(c.id for c in self.candidates)


@dataclass(frozen=True)
class PartitionLimit:
    """Partitions up to and including ``last``, in partition order (the text order of their
    keys)."""

    last: str

    def __post_init__(self) -> None:
        if not self.last.strip():
            raise ValueError("a partition limit must name a partition")

    def admits(self, partition: str) -> bool:
        return partition <= self.last
