"""Health of the cluster and of the application, and the thresholds that stop a run."""

from __future__ import annotations

import statistics
from dataclasses import dataclass
from datetime import datetime

from .stop import Stop, StopReason


@dataclass(frozen=True)
class NodeHealth:
    name: str
    reachable: bool
    run_queue: int | None
    process_count: int | None
    memory_processes_bytes: int | None


@dataclass(frozen=True)
class IndexerTask:
    """A running indexer task; ``database`` is a shard name such as ``shards/<range>/<db>.<ts>``."""

    database: str
    design_document: str
    progress: int | None
    changes_done: int
    total_changes: int

    def concerns(self, database: str) -> bool:
        shard_db = self.database.rsplit("/", 1)[-1]
        return shard_db == database or shard_db.rsplit(".", 1)[0] == database


@dataclass(frozen=True)
class ClusterHealth:
    cluster_nodes: tuple[str, ...]
    all_nodes: tuple[str, ...]
    nodes: tuple[NodeHealth, ...]
    indexer_tasks: tuple[IndexerTask, ...]

    @property
    def missing_nodes(self) -> tuple[str, ...]:
        unreachable = {node.name for node in self.nodes if not node.reachable}
        absent = set(self.cluster_nodes) - set(self.all_nodes)
        return tuple(sorted(unreachable | absent))


@dataclass(frozen=True)
class ProbeSample:
    target: str
    latency_ms: float
    ok: bool
    detail: str


@dataclass(frozen=True)
class ApplicationHealth:
    samples: tuple[ProbeSample, ...]
    sentinel_backlog: int | None
    version: str | None

    @property
    def median_latency_ms(self) -> float | None:
        succeeded = [sample.latency_ms for sample in self.samples if sample.ok]
        return float(statistics.median(succeeded)) if succeeded else None

    @property
    def error_rate(self) -> float:
        if not self.samples:
            return 1.0
        return sum(1 for sample in self.samples if not sample.ok) / len(self.samples)


@dataclass(frozen=True)
class HealthSnapshot:
    taken_at: datetime
    cluster: ClusterHealth
    application: ApplicationHealth


@dataclass(frozen=True)
class HealthThresholds:
    max_response_time_ms: float
    max_error_rate: float
    max_sentinel_backlog: int | None
    expected_nodes: int | None
    rebuild_pending_changes: int

    def __post_init__(self) -> None:
        if not 0.0 <= self.max_error_rate <= 1.0:
            raise ValueError("max_error_rate must be between 0 and 1")
        if self.max_response_time_ms <= 0:
            raise ValueError("max_response_time_ms must be positive")
        if self.expected_nodes is not None and self.expected_nodes < 1:
            raise ValueError("expected_nodes must be at least 1")


def assess_health(
    snapshot: HealthSnapshot, thresholds: HealthThresholds, database: str
) -> tuple[Stop, ...]:
    stops: list[Stop] = []
    cluster = snapshot.cluster
    if cluster.missing_nodes:
        stops.append(
            Stop(StopReason.NODE_MISSING, f"nodes missing: {', '.join(cluster.missing_nodes)}")
        )
    elif (
        thresholds.expected_nodes is not None and len(cluster.all_nodes) < thresholds.expected_nodes
    ):
        stops.append(
            Stop(
                StopReason.NODE_MISSING,
                f"{len(cluster.all_nodes)} node(s) up, {thresholds.expected_nodes} expected",
            )
        )
    for task in cluster.indexer_tasks:
        if task.concerns(database) and task.total_changes > thresholds.rebuild_pending_changes:
            stops.append(
                Stop(
                    StopReason.INDEX_REBUILD_ALARM,
                    f"indexer {task.design_document} on {task.database} has "
                    f"{task.total_changes} changes to process",
                )
            )
            break

    application = snapshot.application
    latency = application.median_latency_ms
    if latency is not None and latency > thresholds.max_response_time_ms:
        stops.append(
            Stop(
                StopReason.APPLICATION_SLOW,
                f"median response time {latency:.0f} ms > {thresholds.max_response_time_ms:.0f} ms",
            )
        )
    if application.error_rate > thresholds.max_error_rate:
        stops.append(
            Stop(
                StopReason.APPLICATION_ERROR_RATE,
                f"error rate {application.error_rate:.0%} > {thresholds.max_error_rate:.0%}",
            )
        )
    backlog = application.sentinel_backlog
    if (
        backlog is not None
        and thresholds.max_sentinel_backlog is not None
        and backlog > thresholds.max_sentinel_backlog
    ):
        stops.append(
            Stop(
                StopReason.SENTINEL_BACKLOG,
                f"sentinel backlog {backlog} > {thresholds.max_sentinel_backlog}",
            )
        )
    return tuple(stops)
