"""Polling of index catch-up and health snapshots, shared by the use cases."""

from __future__ import annotations

import dataclasses
from collections import Counter
from dataclasses import dataclass
from datetime import datetime

from cht_purge.domain.audit import IndexCatchUp
from cht_purge.domain.health import HealthSnapshot, assess_health
from cht_purge.domain.indexes import (
    CatchUpPolicy,
    DatabaseInfo,
    ForcedUpdate,
    ForcedUpdateHistory,
    ForcedUpdatePolicy,
    ForcedUpdateResult,
    IndexLag,
    IndexState,
    WatchedIndex,
    lag_of,
    laggards,
)
from cht_purge.domain.space import SpaceReading
from cht_purge.domain.stop import Stop, StopReason

from .ports import (
    ApplicationHealthProbe,
    Clock,
    ClusterHealthProbe,
    DocumentStore,
    IndexMonitor,
    IndexUpdater,
    UnexpectedResponseError,
)
from .settings import PurgeSettings


@dataclass(frozen=True)
class CatchUpResult:
    """``database`` is the database as the first observation of the wait found it."""

    catch_up: tuple[IndexCatchUp, ...]
    stop: Stop | None
    database: DatabaseInfo


@dataclass(frozen=True)
class Observation:
    database: DatabaseInfo
    lags: tuple[IndexLag, ...]
    states: tuple[IndexState, ...] = ()


class Forcing:
    """Forced updates during the waits of one run; ``history`` outlives each wait."""

    def __init__(
        self, updater: IndexUpdater, policy: ForcedUpdatePolicy, history: ForcedUpdateHistory
    ) -> None:
        self._updater = updater
        self._policy = policy
        self._history = history

    def start_wait(self) -> _ForcedWait:
        return _ForcedWait(self._updater, self._policy, self._history)


class _ForcedWait:
    """The forced updates of one wait. An index just forced rests until the next pause, so the
    others get their turn first and one that keeps falling behind is not asked for at once."""

    def __init__(
        self, updater: IndexUpdater, policy: ForcedUpdatePolicy, history: ForcedUpdateHistory
    ) -> None:
        self._updater = updater
        self._policy = policy
        self._history = history
        self._attempts: Counter[WatchedIndex] = Counter()
        self._seconds: dict[WatchedIndex, float] = {}
        self._last: dict[WatchedIndex, ForcedUpdate] = {}
        self._resting: set[WatchedIndex] = set()

    def force(self, behind: tuple[IndexLag, ...], waited: float, seconds_left: float) -> bool:
        """Force what the policy chooses; whether it was worth observing again at once."""
        chosen = self._policy.choose(
            [lag for lag in behind if lag.index not in self._resting],
            waited,
            self._attempts,
            self._history,
        )
        if not chosen:
            return False
        updates = self._updater.update(chosen, min(self._policy.timeout_seconds, seconds_left))
        self._history.record(updates)
        for update in updates:
            index = update.index
            self._attempts[index] += 1
            self._seconds[index] = self._seconds.get(index, 0.0) + update.seconds
            self._last[index] = update
            self._resting.add(index)
        return any(update.result is ForcedUpdateResult.UPDATED for update in updates)

    def rested(self) -> None:
        self._resting.clear()

    def noted(self, entry: IndexCatchUp) -> IndexCatchUp:
        last = self._last.get(entry.index)
        if last is None:
            return entry
        return dataclasses.replace(
            entry,
            forced_attempts=self._attempts[entry.index],
            forced_seconds=self._seconds[entry.index],
            forced_result=last.result,
            forced_detail=last.detail,
        )


def observe_lags(
    store: DocumentStore, monitor: IndexMonitor, settings: PurgeSettings
) -> Observation:
    """The database first, then its indexes: an index read later can only look further ahead."""
    database = store.database_info()
    states = monitor.observe(settings.indexes)
    if tuple(state.index for state in states) != settings.indexes:
        raise UnexpectedResponseError("index monitor did not report every watched index")
    return Observation(database, tuple(lag_of(state, database) for state in states), states)


def _catch_up(
    first: tuple[IndexLag, ...],
    lags: tuple[IndexLag, ...],
    policy: CatchUpPolicy,
    caught_at: dict[int, float],
    forced: _ForcedWait | None,
) -> tuple[IndexCatchUp, ...]:
    entries = (
        IndexCatchUp(
            index=lag.index,
            caught_up=policy.is_caught_up(lag),
            seconds=caught_at.get(i) if policy.is_caught_up(lag) else None,
            pending_changes=lag.pending_changes,
            purge_seq_behind=lag.purge_seq_behind,
            initial_pending_changes=initial.pending_changes,
            initial_purge_seq_behind=initial.purge_seq_behind,
        )
        for i, (initial, lag) in enumerate(zip(first, lags, strict=True))
    )
    return tuple(entry if forced is None else forced.noted(entry) for entry in entries)


def wait_for_indexes(
    store: DocumentStore,
    monitor: IndexMonitor,
    clock: Clock,
    settings: PurgeSettings,
    forcing: Forcing | None = None,
) -> CatchUpResult:
    """Poll until every watched index has caught up with the database, or a limit is hit. With
    ``forcing``, lagging indexes are also updated by request; only an observation ever says
    that an index has caught up."""
    forced = forcing.start_wait() if forcing is not None else None
    policy = settings.catch_up
    started = clock.monotonic()
    caught_at: dict[int, float] = {}
    first: Observation | None = None
    polls = 0
    while True:
        observation = observe_lags(store, monitor, settings)
        lags = observation.lags
        first = first or observation
        elapsed = clock.monotonic() - started
        for position, lag in enumerate(lags):
            if policy.is_caught_up(lag):
                caught_at.setdefault(position, elapsed)

        alarms = [lag for lag in lags if policy.is_rebuild_alarm(lag)]
        if alarms:
            detail = ", ".join(
                f"{lag.index.label} has {lag.pending_changes} pending" for lag in alarms
            )
            return CatchUpResult(
                _catch_up(first.lags, lags, policy, caught_at, forced),
                Stop(StopReason.INDEX_REBUILD_ALARM, detail),
                first.database,
            )
        behind = laggards(lags, policy)
        if not behind:
            return CatchUpResult(
                _catch_up(first.lags, lags, policy, caught_at, forced), None, first.database
            )
        if elapsed >= settings.catch_up_timeout_seconds:
            detail = ", ".join(
                f"{lag.index.label} ({lag.pending_changes} pending, "
                f"purge_seq {lag.purge_seq_behind} behind)"
                for lag in behind
            )
            return CatchUpResult(
                _catch_up(first.lags, lags, policy, caught_at, forced),
                Stop(
                    StopReason.INDEX_CATCH_UP_TIMEOUT,
                    f"not caught up after {settings.catch_up_timeout_seconds:g}s: {detail}",
                ),
                first.database,
            )
        left = settings.catch_up_timeout_seconds - elapsed
        if forced is not None and forced.force(behind, elapsed, left):
            polls = 0
            continue
        clock.sleep(settings.polling.delay(polls))
        polls += 1
        if forced is not None:
            forced.rested()


def read_space(
    store: DocumentStore, monitor: IndexMonitor, clock: Clock, settings: PurgeSettings
) -> SpaceReading | None:
    """Sizes of the database and its watched indexes; ``None`` when they cannot be read, since
    a size is never a reason to stop."""
    try:
        observation = observe_lags(store, monitor, settings)
    except UnexpectedResponseError:
        return None
    return SpaceReading.of(clock.now(), settings.database, observation.database, observation.states)


def take_snapshot(
    cluster: ClusterHealthProbe, application: ApplicationHealthProbe, clock: Clock
) -> HealthSnapshot:
    return HealthSnapshot(
        taken_at=clock.now(),
        cluster=cluster.cluster_health(),
        application=application.application_health(),
    )


MAX_SLEEP_SECONDS = 600.0


def sleep_until(clock: Clock, moment: datetime) -> None:
    while (remaining := (moment - clock.now()).total_seconds()) > 0:
        clock.sleep(min(remaining, MAX_SLEEP_SECONDS))


def health_after(
    cluster: ClusterHealthProbe,
    application: ApplicationHealthProbe,
    clock: Clock,
    settings: PurgeSettings,
) -> tuple[HealthSnapshot | None, Stop | None]:
    """A snapshot after a batch, and the stop it calls for, if any."""
    try:
        snapshot = take_snapshot(cluster, application, clock)
    except UnexpectedResponseError as error:
        return None, Stop(StopReason.UNEXPECTED_RESPONSE, str(error))
    stops = assess_health(snapshot, settings.health, settings.database)
    if not stops:
        return snapshot, None
    return snapshot, Stop(stops[0].reason, "; ".join(stop.detail for stop in stops))
