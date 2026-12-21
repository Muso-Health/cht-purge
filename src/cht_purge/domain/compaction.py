"""Compactions the server runs next to a purge: what a run saw, and whether it waits for them."""

from __future__ import annotations

import dataclasses
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum

from .health import ActiveTask, CompactionKind


class CompactionAction(StrEnum):
    CONTINUE = "continue"
    WAIT = "wait"


@dataclass(frozen=True)
class CompactionRule:
    """What a run does while a compaction of one kind runs on its database; a wait longer
    than ``max_wait_seconds`` stops the run."""

    action: CompactionAction = CompactionAction.CONTINUE
    max_wait_seconds: float = 3600.0

    def __post_init__(self) -> None:
        if self.max_wait_seconds <= 0:
            raise ValueError("max_wait_seconds must be positive")


@dataclass(frozen=True)
class CompactionPolicy:
    index: CompactionRule = field(default_factory=CompactionRule)
    database: CompactionRule = field(default_factory=CompactionRule)
    poll_seconds: float = 30.0
    clear_readings: int = 3
    """Readings in a row without a blocking compaction that end a wait: the server compacts shard
    after shard, with nothing running for a moment in between."""

    def __post_init__(self) -> None:
        if self.poll_seconds <= 0:
            raise ValueError("poll_seconds must be positive")
        if self.clear_readings < 1:
            raise ValueError("clear_readings must be at least 1")

    def rule(self, kind: CompactionKind) -> CompactionRule:
        return self.index if kind is CompactionKind.INDEX else self.database

    @property
    def waits(self) -> bool:
        return CompactionAction.WAIT in (self.index.action, self.database.action)

    @property
    def longest_wait_seconds(self) -> float:
        """The longest maximum among the rules that wait."""
        rules = (self.index, self.database)
        return max(
            (r.max_wait_seconds for r in rules if r.action is CompactionAction.WAIT), default=0.0
        )

    def blocking(self, tasks: Iterable[ActiveTask], database: str) -> tuple[ActiveTask, ...]:
        """The compactions of ``database`` a run must wait for before its next batch."""
        return tuple(
            task
            for task in tasks
            if task.compaction is not None
            and task.concerns(database)
            and self.rule(task.compaction).action is CompactionAction.WAIT
        )


def _name(kind: CompactionKind | None, design_document: str | None, shard: str | None) -> str:
    subject = f" of {design_document}" if design_document else ""
    return f"{kind} compaction{subject} on {shard}"


@dataclass(frozen=True)
class CompactionSighting:
    """One compaction, of one shard or of one index of a shard, as a run saw it."""

    kind: CompactionKind
    shard: str
    design_document: str | None
    first_seen: datetime
    last_seen: datetime
    phase: str | None = None
    progress: int | None = None
    changes_done: int | None = None
    total_changes: int | None = None

    @property
    def key(self) -> tuple[CompactionKind, str, str | None]:
        return (self.kind, self.shard, self.design_document)

    @property
    def seconds_seen(self) -> float:
        return (self.last_seen - self.first_seen).total_seconds()

    @classmethod
    def of(cls, task: ActiveTask, at: datetime) -> CompactionSighting:
        if task.compaction is None:
            raise ValueError(f"a {task.type} task is not a compaction")
        index = task.compaction is CompactionKind.INDEX
        return cls(
            kind=task.compaction,
            shard=task.database or "",
            design_document=task.design_document if index else None,
            first_seen=at,
            last_seen=at,
            phase=task.phase,
            progress=task.progress,
            changes_done=task.changes_done,
            total_changes=task.total_changes,
        )

    def describe(self) -> str:
        parts = [_name(self.kind, self.design_document, self.shard)]
        if self.phase:
            parts.append(f"phase {self.phase}")
        if self.total_changes is not None:
            done = f"{self.changes_done or 0}/{self.total_changes}"
            if self.progress is not None:
                done += f" ({self.progress}%)"
            parts.append(done)
        return ", ".join(parts)


class WaitVerdict(StrEnum):
    GO = "go"
    HOLD = "hold"
    EXCEEDED = "exceeded"


class WaitOutcome(StrEnum):
    """How a wait ended: the next batch may start, the maximum was exceeded, or something else
    ended it first (the run's deadline, a closing window, a refused answer, the operator)."""

    RESUMED = "resumed"
    EXCEEDED = "exceeded"
    CUT_SHORT = "cut_short"


@dataclass(frozen=True)
class CompactionWaitEnd:
    outcome: WaitOutcome
    waited_seconds: float
    readings: int


class CompactionWait:
    """Decides, from successive readings of the running tasks, whether the next batch may start.

    A first clear reading lets it start. Once held, it takes ``clear_readings`` clear readings in
    a row. Tasks that could not be read (``None``) count as what was last seen still running.
    Each kind is timed from when it was first seen, or from when the tasks became unreadable
    before that.
    """

    def __init__(self, policy: CompactionPolicy, database: str) -> None:
        self._policy = policy
        self._database = database
        self._since: dict[CompactionKind | None, float] = {}
        self._kinds: tuple[CompactionKind | None, ...] = (None,)
        self._clear = 0
        self.readings = 0
        self.held = False
        self.blocking: tuple[ActiveTask, ...] = ()
        """The compactions the latest reading showed; empty when it was clear or unreadable."""
        self.exceeded_detail = ""

    def read(self, tasks: Iterable[ActiveTask] | None, at: float) -> WaitVerdict:
        """``at``: the time of the reading in seconds, on any clock that never goes back."""
        self.readings += 1
        self.blocking = () if tasks is None else self._policy.blocking(tasks, self._database)
        if tasks is not None and not self.blocking:
            self._clear += 1
            done = not self.held or self._clear >= self._policy.clear_readings
            return WaitVerdict.GO if done else WaitVerdict.HOLD
        self.held = True
        self._clear = 0
        if self.blocking:
            self._kinds = tuple(dict.fromkeys(task.compaction for task in self.blocking))
        for kind in self._kinds:
            limit = (
                self._policy.longest_wait_seconds
                if kind is None
                else self._policy.rule(kind).max_wait_seconds
            )
            if at - self._since.setdefault(kind, self._since.get(None, at)) >= limit:
                self.exceeded_detail = f"{self._still(kind)} after waiting {limit:g}s"
                return WaitVerdict.EXCEEDED
        return WaitVerdict.HOLD

    def _still(self, kind: CompactionKind | None) -> str:
        for task in self.blocking:
            if task.compaction is kind:
                name = _name(task.compaction, task.design_document, task.database)
                return f"{name} still running"
        return "the running tasks were still unreadable"


class CompactionLog:
    """The compactions of one database seen during a run, each with its first and last
    sighting and its latest progress."""

    def __init__(self, database: str, sightings: Iterable[CompactionSighting] = ()) -> None:
        self.database = database
        self._seen = {s.key: s for s in sightings}
        self._current: tuple[CompactionSighting, ...] = ()

    def observe(self, at: datetime, tasks: Iterable[ActiveTask]) -> None:
        current: list[CompactionSighting] = []
        for task in tasks:
            if task.compaction is None or not task.concerns(self.database):
                continue
            seen = CompactionSighting.of(task, at)
            earlier = self._seen.get(seen.key)
            if earlier is not None:
                seen = dataclasses.replace(seen, first_seen=earlier.first_seen)
            self._seen[seen.key] = seen
            current.append(seen)
        self._current = tuple(current)

    @property
    def sightings(self) -> tuple[CompactionSighting, ...]:
        return tuple(self._seen.values())

    @property
    def current(self) -> tuple[CompactionSighting, ...]:
        return self._current
