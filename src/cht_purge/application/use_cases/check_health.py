from __future__ import annotations

from dataclasses import dataclass

from cht_purge.application.monitoring import observe_lags, take_snapshot
from cht_purge.application.ports import (
    ApplicationHealthProbe,
    Clock,
    ClusterHealthProbe,
    DocumentStore,
    IndexMonitor,
    UnexpectedResponseError,
)
from cht_purge.application.settings import PurgeSettings
from cht_purge.domain.health import HealthSnapshot, assess_health
from cht_purge.domain.indexes import DatabaseInfo, IndexLag, laggards
from cht_purge.domain.stop import Stop, StopReason


@dataclass(frozen=True)
class HealthReport:
    snapshot: HealthSnapshot | None
    database: DatabaseInfo | None
    lags: tuple[IndexLag, ...]
    laggards: tuple[IndexLag, ...]
    stops: tuple[Stop, ...]

    @property
    def healthy(self) -> bool:
        return not self.stops


class CheckHealth:
    """Read-only snapshot of cluster, application and index state against the thresholds."""

    def __init__(
        self,
        store: DocumentStore,
        monitor: IndexMonitor,
        cluster: ClusterHealthProbe,
        application: ApplicationHealthProbe,
        clock: Clock,
        settings: PurgeSettings,
    ) -> None:
        self._store = store
        self._monitor = monitor
        self._cluster = cluster
        self._application = application
        self._clock = clock
        self._settings = settings

    def execute(self) -> HealthReport:
        snapshot: HealthSnapshot | None = None
        database: DatabaseInfo | None = None
        lags: tuple[IndexLag, ...] = ()
        try:
            snapshot = take_snapshot(self._cluster, self._application, self._clock)
            observation = observe_lags(self._store, self._monitor, self._settings)
            database, lags = observation.database, observation.lags
        except UnexpectedResponseError as error:
            return HealthReport(
                snapshot, database, lags, (), (Stop(StopReason.UNEXPECTED_RESPONSE, str(error)),)
            )
        stops = list(assess_health(snapshot, self._settings.health, self._settings.database))
        policy = self._settings.catch_up
        alarms = [lag for lag in lags if policy.is_rebuild_alarm(lag)]
        if alarms:
            stops.append(
                Stop(
                    StopReason.INDEX_REBUILD_ALARM,
                    ", ".join(
                        f"{lag.index.label} has {lag.pending_changes} pending" for lag in alarms
                    ),
                )
            )
        return HealthReport(snapshot, database, lags, laggards(lags, policy), tuple(stops))
