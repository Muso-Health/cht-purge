"""Where the wall-clock time of a batch or a run goes."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from statistics import median
from types import MappingProxyType


class Phase(StrEnum):
    FETCH = "fetch"
    PURGE = "purge"
    CATCH_UP = "catch_up"
    PAUSE = "pause"
    STATE = "state"
    HEALTH = "health"
    WAITING = "waiting"
    OTHER = "other"

    @property
    def label(self) -> str:
        return _LABELS[self]


_LABELS = {
    Phase.FETCH: "fetch",
    Phase.PURGE: "purge",
    Phase.CATCH_UP: "index catch-up",
    Phase.PAUSE: "pause",
    Phase.STATE: "state recording",
    Phase.HEALTH: "health checks",
    Phase.WAITING: "waiting for a window or a compaction",
    Phase.OTHER: "other",
}


@dataclass(frozen=True)
class PhaseTimes:
    """Seconds per phase. ``completed`` puts what no phase accounts for under ``other``, so
    the parts add up to the total."""

    seconds: Mapping[Phase, float] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if any(value < 0 for value in self.seconds.values()):
            raise ValueError("a phase cannot last a negative time")
        object.__setattr__(self, "seconds", MappingProxyType(dict(self.seconds)))

    def __getitem__(self, phase: Phase) -> float:
        return self.seconds.get(phase, 0.0)

    def __add__(self, other: PhaseTimes) -> PhaseTimes:
        return self.plus(other.seconds.items())

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, PhaseTimes):
            return NotImplemented
        return all(self[phase] == other[phase] for phase in Phase)

    def __hash__(self) -> int:
        return hash(tuple(self[phase] for phase in Phase))

    def plus(self, items: Iterable[tuple[Phase, float]]) -> PhaseTimes:
        totals = dict(self.seconds)
        for phase, seconds in items:
            totals[phase] = totals.get(phase, 0.0) + seconds
        return PhaseTimes(totals)

    @property
    def accounted(self) -> float:
        return sum(value for phase, value in self.seconds.items() if phase is not Phase.OTHER)

    def completed(self, total: float) -> PhaseTimes:
        totals = dict(self.seconds)
        totals[Phase.OTHER] = max(0.0, total - self.accounted)
        return PhaseTimes(totals)

    @property
    def total(self) -> float:
        return sum(self.seconds.values())


@dataclass(frozen=True)
class RunTiming:
    """The wall-clock duration of a run and its breakdown, which adds up to it."""

    wall_seconds: float
    phases: PhaseTimes

    def __post_init__(self) -> None:
        if self.wall_seconds < 0:
            raise ValueError("a run cannot last a negative time")

    @classmethod
    def of(cls, wall_seconds: float, phases: PhaseTimes) -> RunTiming:
        return cls(wall_seconds, phases.completed(wall_seconds))

    def per_hour(self, count: int) -> float | None:
        if self.wall_seconds <= 0:
            return None
        return count * 3600 / self.wall_seconds


LONG_CATCH_UP_SECONDS = 30.0
"""A batch that waits longer than this for its indexes counts as a long wait."""


@dataclass(frozen=True)
class CatchUpWaits:
    """How long the batches of a run waited for the indexes, before and after their purge."""

    median_seconds: float
    max_seconds: float
    long_waits: int
    """Batches that waited more than ``LONG_CATCH_UP_SECONDS``."""

    @classmethod
    def of(cls, seconds: Sequence[float]) -> CatchUpWaits | None:
        if not seconds:
            return None
        return cls(median(seconds), max(seconds), sum(s > LONG_CATCH_UP_SECONDS for s in seconds))
