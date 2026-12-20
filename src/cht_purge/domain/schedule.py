"""Operating windows: when batches may start, and at what pace."""

from __future__ import annotations

import dataclasses
import re
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta, tzinfo
from enum import IntEnum, StrEnum

from .pace import Pace, PaceOverride
from .stop import Stop, StopReason

SEARCH_DAYS = 400
_RANGE = re.compile(r"^(\d{2}):(\d{2})-(\d{2}):(\d{2})$")


class Weekday(IntEnum):
    MONDAY = 0
    TUESDAY = 1
    WEDNESDAY = 2
    THURSDAY = 3
    FRIDAY = 4
    SATURDAY = 5
    SUNDAY = 6


class WhenClosed(StrEnum):
    """What a run does when no window is open: end, or sleep until the next one opens."""

    STOP = "stop"
    WAIT = "wait"


@dataclass(frozen=True)
class TimeRange:
    """Local wall-clock times. An end at or before the start runs into the next day."""

    start: time
    end: time

    @classmethod
    def parse(cls, text: str) -> TimeRange:
        match = _RANGE.match(text.strip())
        if match is None:
            raise ValueError(f"time range {text!r} must look like HH:MM-HH:MM")
        h1, m1, h2, m2 = (int(part) for part in match.groups())
        return cls(time(h1, m1), time(h2, m2))

    @property
    def overnight(self) -> bool:
        return self.end <= self.start

    def on(self, day: date, zone: tzinfo) -> tuple[datetime, datetime]:
        start = datetime.combine(day, self.start, tzinfo=zone)
        end_day = day + timedelta(days=1) if self.overnight else day
        return start, datetime.combine(end_day, self.end, tzinfo=zone)


@dataclass(frozen=True)
class Window:
    name: str
    days: frozenset[Weekday]
    hours: TimeRange
    pace: Pace

    def __post_init__(self) -> None:
        if not self.name:
            raise ValueError("a window needs a name")
        if not self.days:
            raise ValueError(f"window {self.name!r} needs at least one day")


@dataclass(frozen=True)
class DateExclusion:
    day: date

    def intervals(self, day: date, zone: tzinfo) -> Iterator[tuple[datetime, datetime]]:
        if day == self.day:
            yield _whole_days(day, day, zone)


@dataclass(frozen=True)
class DateRangeExclusion:
    """From ``first`` to ``last``, both included."""

    first: date
    last: date

    def __post_init__(self) -> None:
        if self.last < self.first:
            raise ValueError(
                f"exclusion must start on or before its last day: {self.first} > {self.last}"
            )

    def intervals(self, day: date, zone: tzinfo) -> Iterator[tuple[datetime, datetime]]:
        if self.first <= day <= self.last:
            yield _whole_days(self.first, self.last, zone)


@dataclass(frozen=True)
class RecurringExclusion:
    days: frozenset[Weekday]
    hours: TimeRange

    def __post_init__(self) -> None:
        if not self.days:
            raise ValueError("a recurring exclusion needs at least one day")

    def intervals(self, day: date, zone: tzinfo) -> Iterator[tuple[datetime, datetime]]:
        if Weekday(day.weekday()) in self.days:
            yield self.hours.on(day, zone)


type Exclusion = DateExclusion | DateRangeExclusion | RecurringExclusion


def _whole_days(first: date, last: date, zone: tzinfo) -> tuple[datetime, datetime]:
    start = datetime.combine(first, time(0), tzinfo=zone)
    return start, datetime.combine(last + timedelta(days=1), time(0), tzinfo=zone)


@dataclass(frozen=True)
class WindowState:
    open: bool
    window: Window | None
    closes_at: datetime | None
    next_opens_at: datetime | None


@dataclass(frozen=True)
class WindowSpan:
    """When a window is open: from ``opens_at`` (included) to ``closes_at`` (excluded)."""

    name: str
    opens_at: datetime
    closes_at: datetime

    def contains(self, moment: datetime) -> bool:
        return self.opens_at <= moment < self.closes_at


@dataclass(frozen=True)
class Schedule:
    """Weekly windows in one time zone; exclusions override windows; the first window listed wins
    where windows overlap."""

    zone: tzinfo
    windows: tuple[Window, ...]
    exclusions: tuple[Exclusion, ...] = ()

    def paced(self, override: PaceOverride) -> Schedule:
        """The same windows, each with its pace overridden."""
        windows = tuple(dataclasses.replace(w, pace=override.apply(w.pace)) for w in self.windows)
        return dataclasses.replace(self, windows=windows)

    def at(self, moment: datetime) -> WindowState:
        if moment.tzinfo is None:
            raise ValueError("a moment without time zone cannot be placed in a schedule")
        moment = moment.astimezone(UTC)
        match = self._window_at(moment)
        if match is not None:
            window, end = match
            return WindowState(True, window, self._close(moment, end), None)
        return WindowState(False, None, None, self._next_opening(moment))

    def outlook(self, moment: datetime) -> WindowSpan | None:
        """The window open at ``moment`` from then on, or else the next one; None if none opens."""
        state = self.at(moment)
        if state.open:
            assert state.window is not None
            assert state.closes_at is not None
            return WindowSpan(state.window.name, moment, state.closes_at)
        if state.next_opens_at is None:
            return None
        upcoming = self.at(state.next_opens_at)
        assert upcoming.window is not None
        assert upcoming.closes_at is not None
        return WindowSpan(upcoming.window.name, state.next_opens_at, upcoming.closes_at)

    def _local_day(self, moment: datetime) -> date:
        return moment.astimezone(self.zone).date()

    def _window_intervals(self, day: date) -> Iterator[tuple[Window, datetime, datetime]]:
        weekday = Weekday(day.weekday())
        for window in self.windows:
            if weekday in window.days:
                start, end = window.hours.on(day, self.zone)
                yield window, start, end

    def _exclusion_intervals(self, day: date) -> Iterator[tuple[datetime, datetime]]:
        for exclusion in self.exclusions:
            yield from exclusion.intervals(day, self.zone)

    def _excluded(self, moment: datetime) -> datetime | None:
        """End of the exclusion covering the moment, if any."""
        today = self._local_day(moment)
        ends = [
            end
            for offset in (-1, 0)
            for start, end in self._exclusion_intervals(today + timedelta(days=offset))
            if start <= moment < end
        ]
        return max(ends, default=None)

    def _window_at(self, moment: datetime) -> tuple[Window, datetime] | None:
        if self._excluded(moment) is not None:
            return None
        today = self._local_day(moment)
        for window in self.windows:
            for day in (today - timedelta(days=1), today):
                if Weekday(day.weekday()) not in window.days:
                    continue
                start, end = window.hours.on(day, self.zone)
                if start <= moment < end:
                    return window, end
        return None

    def _close(self, moment: datetime, end: datetime) -> datetime:
        today = self._local_day(moment)
        days = (end.astimezone(self.zone).date() - today).days
        starts = [
            start
            for offset in range(days + 1)
            for start, _ in self._exclusion_intervals(today + timedelta(days=offset))
            if moment < start < end
        ]
        return min([end, *starts])

    def _next_opening(self, moment: datetime) -> datetime | None:
        if not self.windows:
            return None
        today = self._local_day(moment)
        for offset in range(-1, SEARCH_DAYS):
            day = today + timedelta(days=offset)
            points = sorted(
                {start for _, start, _ in self._window_intervals(day)}
                | {end for _, end in self._exclusion_intervals(day)}
            )
            for point in points:
                if point > moment and self._window_at(point) is not None:
                    return point
        return None


@dataclass(frozen=True)
class Proceed:
    pace: Pace
    window: str | None


@dataclass(frozen=True)
class WaitUntil:
    moment: datetime


def gate(
    schedule: Schedule | None,
    default_pace: Pace,
    now: datetime,
    deadline: datetime | None,
    *,
    when_closed: WhenClosed,
) -> Proceed | WaitUntil | Stop:
    """Whether the next batch may start now."""
    if deadline is not None and now >= deadline:
        return Stop(StopReason.MAX_DURATION_REACHED, f"run deadline {deadline.isoformat()}")
    if schedule is None:
        return Proceed(default_pace, None)
    state = schedule.at(now)
    if state.window is not None:
        return Proceed(state.window.pace, state.window.name)
    return _closed(state.next_opens_at, deadline, when_closed)


def _closed(
    opens: datetime | None, deadline: datetime | None, when_closed: WhenClosed
) -> WaitUntil | Stop:
    if opens is None:
        return Stop(StopReason.WINDOW_CLOSED, "no operating window opens again")
    if when_closed is WhenClosed.STOP:
        return Stop(StopReason.WINDOW_CLOSED, f"next window opens at {opens.isoformat()}")
    if deadline is not None and opens >= deadline:
        return Stop(
            StopReason.MAX_DURATION_REACHED,
            f"next window opens at {opens.isoformat()}, after the run deadline",
        )
    return WaitUntil(opens)
