"""Polling of index catch-up and health snapshots, shared by the use cases."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from cht_purge.domain.audit import IndexCatchUp
from cht_purge.domain.health import HealthSnapshot, assess_health
from cht_purge.domain.indexes import (
    CatchUpPolicy,
    DatabaseInfo,
    IndexLag,
    IndexState,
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
) -> tuple[IndexCatchUp, ...]:
    return tuple(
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


def wait_for_indexes(
    store: DocumentStore, monitor: IndexMonitor, clock: Clock, settings: PurgeSettings
) -> CatchUpResult:
    """Poll until every watched index has caught up with the database, or a limit is hit."""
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
                _catch_up(first.lags, lags, policy, caught_at),
                Stop(StopReason.INDEX_REBUILD_ALARM, detail),
                first.database,
            )
        behind = laggards(lags, policy)
        if not behind:
            return CatchUpResult(
                _catch_up(first.lags, lags, policy, caught_at), None, first.database
            )
        if elapsed >= settings.catch_up_timeout_seconds:
            detail = ", ".join(
                f"{lag.index.label} ({lag.pending_changes} pending, "
                f"purge_seq {lag.purge_seq_behind} behind)"
                for lag in behind
            )
            return CatchUpResult(
                _catch_up(first.lags, lags, policy, caught_at),
                Stop(
                    StopReason.INDEX_CATCH_UP_TIMEOUT,
                    f"not caught up after {settings.catch_up_timeout_seconds:g}s: {detail}",
                ),
                first.database,
            )
        clock.sleep(settings.polling.delay(polls))
        polls += 1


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
