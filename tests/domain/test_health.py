from datetime import UTC, datetime

import pytest

from cht_purge.domain.health import (
    ApplicationHealth,
    ClusterHealth,
    HealthSnapshot,
    HealthThresholds,
    IndexerTask,
    NodeHealth,
    ProbeSample,
    assess_health,
)
from cht_purge.domain.stop import StopReason

NOW = datetime(2026, 1, 1, tzinfo=UTC)
THRESHOLDS = HealthThresholds(
    max_response_time_ms=1000,
    max_error_rate=0.0,
    max_sentinel_backlog=500,
    expected_nodes=2,
    rebuild_pending_changes=10_000,
)


def node(name: str, *, reachable: bool = True) -> NodeHealth:
    return NodeHealth(name, reachable, run_queue=1, process_count=100, memory_processes_bytes=1)


def cluster(
    *,
    cluster_nodes: tuple[str, ...] = ("a", "b"),
    all_nodes: tuple[str, ...] = ("a", "b"),
    nodes: tuple[NodeHealth, ...] | None = None,
    tasks: tuple[IndexerTask, ...] = (),
) -> ClusterHealth:
    return ClusterHealth(
        cluster_nodes=cluster_nodes,
        all_nodes=all_nodes,
        nodes=nodes if nodes is not None else tuple(node(n) for n in all_nodes),
        indexer_tasks=tasks,
    )


def app(*latencies: float, failures: int = 0, backlog: int | None = 0) -> ApplicationHealth:
    samples = tuple(ProbeSample("/api/info", lat, ok=True, detail="200") for lat in latencies)
    samples += tuple(ProbeSample("/api/info", 5.0, ok=False, detail="500") for _ in range(failures))
    return ApplicationHealth(samples=samples, sentinel_backlog=backlog, version="5.3.3")


def reasons(snapshot: HealthSnapshot, database: str = "medic") -> list[StopReason]:
    return [stop.reason for stop in assess_health(snapshot, THRESHOLDS, database)]


class TestApplicationHealth:
    def test_median_latency_and_error_rate(self) -> None:
        health = app(100, 300, 200, failures=1)
        assert health.median_latency_ms == 200
        assert health.error_rate == 0.25

    def test_empty_samples(self) -> None:
        health = ApplicationHealth(samples=(), sentinel_backlog=None, version=None)
        assert health.median_latency_ms is None
        assert health.error_rate == 1.0


class TestClusterHealth:
    def test_missing_nodes_include_absent_and_unreachable(self) -> None:
        health = cluster(
            cluster_nodes=("a", "b", "c"),
            all_nodes=("a", "b"),
            nodes=(node("a"), node("b", reachable=False)),
        )
        assert health.missing_nodes == ("b", "c")


class TestAssessHealth:
    def test_healthy_snapshot_has_no_stop(self) -> None:
        assert reasons(HealthSnapshot(NOW, cluster(), app(100, 200))) == []

    def test_slow_application(self) -> None:
        assert reasons(HealthSnapshot(NOW, cluster(), app(1500, 1500, 10))) == [
            StopReason.APPLICATION_SLOW
        ]

    def test_error_rate(self) -> None:
        assert reasons(HealthSnapshot(NOW, cluster(), app(100, failures=1))) == [
            StopReason.APPLICATION_ERROR_RATE
        ]

    def test_sentinel_backlog(self) -> None:
        assert reasons(HealthSnapshot(NOW, cluster(), app(100, backlog=501))) == [
            StopReason.SENTINEL_BACKLOG
        ]

    def test_unknown_backlog_is_not_an_alert(self) -> None:
        assert reasons(HealthSnapshot(NOW, cluster(), app(100, backlog=None))) == []

    def test_node_missing_from_membership(self) -> None:
        snapshot = HealthSnapshot(
            NOW, cluster(cluster_nodes=("a", "b"), all_nodes=("a",)), app(100)
        )
        assert StopReason.NODE_MISSING in reasons(snapshot)

    def test_fewer_nodes_than_expected(self) -> None:
        snapshot = HealthSnapshot(NOW, cluster(cluster_nodes=("a",), all_nodes=("a",)), app(100))
        assert reasons(snapshot) == [StopReason.NODE_MISSING]

    def test_indexer_rebuild_on_target_database(self) -> None:
        task = IndexerTask(
            "shards/00000000-1fffffff/medic.1700000000", "_design/medic", 1, 0, 20_000
        )
        assert reasons(HealthSnapshot(NOW, cluster(tasks=(task,)), app(100))) == [
            StopReason.INDEX_REBUILD_ALARM
        ]

    def test_indexer_on_other_database_is_ignored(self) -> None:
        task = IndexerTask(
            "shards/00000000-1fffffff/medic-sentinel.1700000000", "_design/x", 1, 0, 20_000
        )
        assert reasons(HealthSnapshot(NOW, cluster(tasks=(task,)), app(100))) == []

    @pytest.mark.parametrize("value", [-1.0, 1.5])
    def test_thresholds_validate_error_rate(self, value: float) -> None:
        with pytest.raises(ValueError, match="max_error_rate"):
            HealthThresholds(1000, value, None, None, 10)
