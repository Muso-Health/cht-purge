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
    stalled_after_seconds: float = 600.0
    """How long a listed compaction must have shown no progress to be stalled, and no longer
    waited for: the server suspends compactions outside its own compaction window and leaves
    them listed."""

    def __post_init__(self) -> None:
        if self.poll_seconds <= 0:
            raise ValueError("poll_seconds must be positive")
        if self.clear_readings < 1:
            raise ValueError("clear_readings must be at least 1")
        if self.stalled_after_seconds <= 0:
            raise ValueError("stalled_after_seconds must be positive")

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


def _describe(
    kind: CompactionKind | None,
    design_document: str | None,
    shard: str | None,
    phase: str | None,
    progress: int | None,
    changes_done: int | None,
    total_changes: int | None,
) -> str:
    parts = [_name(kind, design_document, shard)]
    if phase:
        parts.append(f"phase {phase}")
    if total_changes is not None:
        done = f"{changes_done or 0}/{total_changes}"
        if progress is not None:
            done += f" ({progress}%)"
        parts.append(done)
    return ", ".join(parts)


_Key = tuple[CompactionKind | None, str, str | None]
_Progress = tuple[datetime | None, str | None, int | None, int | None]


def _key(task: ActiveTask) -> _Key:
    index = task.compaction is CompactionKind.INDEX
    return (task.compaction, task.database or "", task.design_document if index else None)


class StallClock(StrEnum):
    """How the time without progress was measured: the task's last update against the server's
    clock in the same answer, or, without them, the run's own successive readings."""

    SERVER = "server"
    READINGS = "readings"


@dataclass(frozen=True)
class StalledCompaction:
    """A listed compaction that had shown no progress for ``stalled_seconds``."""

    task: ActiveTask
    stalled_seconds: float
    measured_by: StallClock

    @property
    def key(self) -> _Key:
        return _key(self.task)

    def describe(self) -> str:
        task = self.task
        head = _describe(
            task.compaction,
            task.design_document if task.compaction is CompactionKind.INDEX else None,
            task.database,
            task.phase,
            task.progress,
            task.changes_done,
            task.total_changes,
        )
        return f"{head}, no progress for {self.stalled_seconds:.0f}s"


class CompactionProgress:
    """Tells the compactions that progress from those that have stalled, over a whole run.

    A task's last update is compared with the server's clock of the same answer, so no clock of
    this side matters and one reading is enough. Without both, a task stalls once its update
    time, phase and progress have not changed over ``stalled_after_seconds`` of readings.
    """

    def __init__(self, stalled_after_seconds: float) -> None:
        self._after = stalled_after_seconds
        self._unchanged: dict[_Key, tuple[_Progress, float]] = {}
        self._stalled: frozenset[_Key] = frozenset()
        self.newly_stalled: tuple[StalledCompaction, ...] = ()
        """The stalled compactions of the latest reading that were not stalled at the one
        before."""

    def stalled(self, tasks: Iterable[ActiveTask], at: float) -> tuple[StalledCompaction, ...]:
        """``at``: the time of the reading in seconds, on any clock that never goes back."""
        unchanged: dict[_Key, tuple[_Progress, float]] = {}
        found: list[StalledCompaction] = []
        for task in tasks:
            key = _key(task)
            state = (task.updated_on, task.phase, task.changes_done, task.progress)
            earlier = self._unchanged.get(key)
            since = earlier[1] if earlier is not None and earlier[0] == state else at
            unchanged[key] = (state, since)
            idle, clock = task.idle_seconds, StallClock.SERVER
            if idle is None:
                idle, clock = at - since, StallClock.READINGS
            if idle >= self._after:
                found.append(StalledCompaction(task, idle, clock))
        self._unchanged = unchanged
        self.newly_stalled = tuple(s for s in found if s.key not in self._stalled)
        self._stalled = frozenset(s.key for s in found)
        return tuple(found)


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
    stalled_seconds: float | None = None
    """The longest time without progress it was seen with while ignored as stalled; None when
    it never was."""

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
        text = _describe(
            self.kind,
            self.design_document,
            self.shard,
            self.phase,
            self.progress,
            self.changes_done,
            self.total_changes,
        )
        if self.stalled_seconds is not None:
            text += f", ignored as stalled after {self.stalled_seconds:.0f}s without progress"
        return text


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
    stalled: tuple[StalledCompaction, ...] = ()
    """The compactions the wait ignored as stalled, as last seen."""


class CompactionWait:
    """Decides, from successive readings of the running tasks, whether the next batch may start.

    A first clear reading lets it start. Once held, it takes ``clear_readings`` clear readings in
    a row. A stalled compaction leaves a reading clear. Tasks that could not be read (``None``)
    count as what was last seen still running. Each kind is timed from when it was first seen,
    or from when the tasks became unreadable before that.
    """

    def __init__(
        self,
        policy: CompactionPolicy,
        database: str,
        progress: CompactionProgress | None = None,
    ) -> None:
        self._policy = policy
        self._database = database
        self._progress = progress or CompactionProgress(policy.stalled_after_seconds)
        self._since: dict[CompactionKind | None, float] = {}
        self._kinds: tuple[CompactionKind | None, ...] = (None,)
        self._clear = 0
        self.readings = 0
        self.held = False
        self.blocking: tuple[ActiveTask, ...] = ()
        """The compactions the latest reading showed; empty when it was clear or unreadable."""
        self.stalled: tuple[StalledCompaction, ...] = ()
        """The compactions the latest reading ignored as stalled."""
        self.newly_stalled: tuple[StalledCompaction, ...] = ()
        """Those of them not stalled at the reading before, in this wait or an earlier one."""
        self._ignored: dict[_Key, StalledCompaction] = {}
        self.exceeded_detail = ""

    @property
    def ignored(self) -> tuple[StalledCompaction, ...]:
        """Every compaction ignored as stalled since the wait began, as last seen."""
        return tuple(self._ignored.values())

    def read(self, tasks: Iterable[ActiveTask] | None, at: float) -> WaitVerdict:
        """``at``: the time of the reading in seconds, on any clock that never goes back."""
        self.readings += 1
        self.blocking = self.stalled = self.newly_stalled = ()
        if tasks is not None:
            waited_for = self._policy.blocking(tasks, self._database)
            self.stalled = self._progress.stalled(waited_for, at)
            self.newly_stalled = self._progress.newly_stalled
            self._ignored.update((s.key, s) for s in self.stalled)
            ignored = {s.key for s in self.stalled}
            self.blocking = tuple(t for t in waited_for if _key(t) not in ignored)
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

    def observe(
        self,
        at: datetime,
        tasks: Iterable[ActiveTask],
        stalled: Iterable[StalledCompaction] = (),
    ) -> None:
        """``stalled``: those of ``tasks`` a wait ignored as stalled."""
        idle = {s.key: s.stalled_seconds for s in stalled}
        current: list[CompactionSighting] = []
        for task in tasks:
            if task.compaction is None or not task.concerns(self.database):
                continue
            seen = CompactionSighting.of(task, at)
            seen = dataclasses.replace(seen, stalled_seconds=idle.get(_key(task)))
            earlier = self._seen.get(seen.key)
            if earlier is not None:
                longest = max(
                    (s for s in (earlier.stalled_seconds, seen.stalled_seconds) if s is not None),
                    default=None,
                )
                seen = dataclasses.replace(
                    seen, first_seen=earlier.first_seen, stalled_seconds=longest
                )
            self._seen[seen.key] = seen
            current.append(seen)
        self._current = tuple(current)

    @property
    def sightings(self) -> tuple[CompactionSighting, ...]:
        return tuple(self._seen.values())

    @property
    def current(self) -> tuple[CompactionSighting, ...]:
        return self._current
