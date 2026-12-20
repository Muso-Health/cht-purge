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

    def __post_init__(self) -> None:
        if self.poll_seconds <= 0:
            raise ValueError("poll_seconds must be positive")

    def rule(self, kind: CompactionKind) -> CompactionRule:
        return self.index if kind is CompactionKind.INDEX else self.database

    @property
    def waits(self) -> bool:
        return CompactionAction.WAIT in (self.index.action, self.database.action)

    def blocking(self, tasks: Iterable[ActiveTask], database: str) -> tuple[ActiveTask, ...]:
        """The compactions of ``database`` a run must wait for before its next batch."""
        return tuple(
            task
            for task in tasks
            if task.compaction is not None
            and task.concerns(database)
            and self.rule(task.compaction).action is CompactionAction.WAIT
        )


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

    def describe(self, *, progress: bool = True) -> str:
        subject = f" of {self.design_document}" if self.design_document else ""
        parts = [f"{self.kind} compaction{subject} on {self.shard}"]
        if not progress:
            return parts[0]
        if self.phase:
            parts.append(f"phase {self.phase}")
        if self.total_changes is not None:
            done = f"{self.changes_done or 0}/{self.total_changes}"
            if self.progress is not None:
                done += f" ({self.progress}%)"
            parts.append(done)
        return ", ".join(parts)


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
