"""Health of the cluster and of the application, and the thresholds that stop a run."""

from __future__ import annotations

import statistics
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from .stop import Stop, StopReason


@dataclass(frozen=True)
class NodeHealth:
    name: str
    reachable: bool
    run_queue: int | None
    process_count: int | None
    memory_processes_bytes: int | None


class TaskKind(StrEnum):
    """Types of active task the server reports; anything else is ``OTHER``."""

    INDEXER = "indexer"
    SEARCH_INDEXER = "search_indexer"
    VIEW_COMPACTION = "view_compaction"
    DATABASE_COMPACTION = "database_compaction"
    REPLICATION = "replication"
    OTHER = "other"


class CompactionKind(StrEnum):
    INDEX = "index"
    DATABASE = "database"


_COMPACTIONS = {
    TaskKind.VIEW_COMPACTION: CompactionKind.INDEX,
    TaskKind.DATABASE_COMPACTION: CompactionKind.DATABASE,
}


@dataclass(frozen=True)
class ActiveTask:
    """A task the server reported as running, as it reported it.

    ``type`` is the reported type, kept even when unknown; ``database`` is a shard name such as
    ``shards/<range>/<db>.<ts>``; ``index`` names a Nouveau index. ``updated_on`` is when the
    task last reported progress and ``reported_at`` the server's clock when it answered, both
    on the server's clock.
    """

    type: str
    database: str | None
    design_document: str | None = None
    index: str | None = None
    phase: str | None = None
    progress: int | None = None
    changes_done: int | None = None
    total_changes: int | None = None
    node: str | None = None
    detail: str | None = None
    updated_on: datetime | None = None
    reported_at: datetime | None = None

    @property
    def idle_seconds(self) -> float | None:
        """How long the task had reported no progress when the server answered, if known."""
        if self.updated_on is None or self.reported_at is None:
            return None
        return max((self.reported_at - self.updated_on).total_seconds(), 0.0)

    @property
    def kind(self) -> TaskKind:
        try:
            return TaskKind(self.type)
        except ValueError:
            return TaskKind.OTHER

    @property
    def builds_index(self) -> bool:
        return self.kind in (TaskKind.INDEXER, TaskKind.SEARCH_INDEXER)

    @property
    def compaction(self) -> CompactionKind | None:
        return _COMPACTIONS.get(self.kind)

    @property
    def database_name(self) -> str | None:
        """The database of a shard name such as ``shards/<range>/<db>.<ts>``."""
        if self.database is None:
            return None
        name = (
            self.database.rsplit("/", 1)[-1]
            if self.database.startswith("shards/")
            else (self.database)
        )
        stem, _, suffix = name.rpartition(".")
        return stem if stem and suffix.isdigit() else name

    def concerns(self, database: str) -> bool:
        return self.database_name == database

    @property
    def subject(self) -> str:
        """What the task works on, such as ``_design/medic index search``."""
        parts = [p for p in (self.design_document, self.index and f"index {self.index}") if p]
        return " ".join(parts)

    def describe(self) -> str:
        head = self.type
        if self.compaction is not None and self.subject:
            head += f" of {self.subject}"
        elif self.subject:
            head += f" {self.subject}"
        if self.database is not None:
            head += f" on {self.database}"
        parts = [head]
        if self.phase:
            parts.append(f"phase {self.phase}")
        if self.total_changes is not None:
            changes = f"{self.changes_done or 0}/{self.total_changes} changes"
            if self.progress is not None:
                changes += f" ({self.progress}%)"
            parts.append(changes)
        if self.detail:
            parts.append(self.detail)
        return ", ".join(parts)


@dataclass(frozen=True)
class ClusterHealth:
    cluster_nodes: tuple[str, ...]
    all_nodes: tuple[str, ...]
    nodes: tuple[NodeHealth, ...]
    active_tasks: tuple[ActiveTask, ...]

    @property
    def missing_nodes(self) -> tuple[str, ...]:
        unreachable = {node.name for node in self.nodes if not node.reachable}
        absent = set(self.cluster_nodes) - set(self.all_nodes)
        return tuple(sorted(unreachable | absent))

    def tasks_on(self, database: str) -> tuple[ActiveTask, ...]:
        return tuple(task for task in self.active_tasks if task.concerns(database))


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
    for task in cluster.tasks_on(database):
        total = task.total_changes
        if task.builds_index and total is not None and total > thresholds.rebuild_pending_changes:
            stops.append(
                Stop(
                    StopReason.INDEX_REBUILD_ALARM,
                    f"{task.type} {task.subject} on {task.database} has {total} changes to process",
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
