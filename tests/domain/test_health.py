import dataclasses
from datetime import UTC, datetime, timedelta

import pytest

from cht_purge.domain.health import (
    ActiveTask,
    ApplicationHealth,
    ClusterHealth,
    CompactionKind,
    HealthSnapshot,
    HealthThresholds,
    NodeHealth,
    ProbeSample,
    TaskKind,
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


SHARD = "shards/00000000-1fffffff/medic.1700000000"


def indexer(database: str = SHARD, *, total: int = 10) -> ActiveTask:
    return ActiveTask(
        type="indexer",
        database=database,
        design_document="_design/medic",
        progress=1,
        changes_done=0,
        total_changes=total,
    )


def node(name: str, *, reachable: bool = True) -> NodeHealth:
    return NodeHealth(name, reachable, run_queue=1, process_count=100, memory_processes_bytes=1)


def cluster(
    *,
    cluster_nodes: tuple[str, ...] = ("a", "b"),
    all_nodes: tuple[str, ...] = ("a", "b"),
    nodes: tuple[NodeHealth, ...] | None = None,
    tasks: tuple[ActiveTask, ...] = (),
) -> ClusterHealth:
    return ClusterHealth(
        cluster_nodes=cluster_nodes,
        all_nodes=all_nodes,
        nodes=nodes if nodes is not None else tuple(node(n) for n in all_nodes),
        active_tasks=tasks,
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
        task = indexer("shards/00000000-1fffffff/medic.1700000000", total=20_000)
        stops = assess_health(
            HealthSnapshot(NOW, cluster(tasks=(task,)), app(100)), THRESHOLDS, "medic"
        )
        assert [s.reason for s in stops] == [StopReason.INDEX_REBUILD_ALARM]
        assert stops[0].detail == (
            "indexer _design/medic on shards/00000000-1fffffff/medic.1700000000 "
            "has 20000 changes to process"
        )

    def test_nouveau_indexer_rebuild_names_the_index(self) -> None:
        task = ActiveTask(
            type="search_indexer",
            database=SHARD,
            design_document="_design/medic",
            index="contacts_by_freetext",
            changes_done=0,
            total_changes=20_000,
        )
        stops = assess_health(
            HealthSnapshot(NOW, cluster(tasks=(task,)), app(100)), THRESHOLDS, "medic"
        )
        assert [s.reason for s in stops] == [StopReason.INDEX_REBUILD_ALARM]
        assert "search_indexer _design/medic index contacts_by_freetext" in stops[0].detail

    def test_indexer_on_other_database_is_ignored(self) -> None:
        task = indexer("shards/00000000-1fffffff/medic-sentinel.1700000000", total=20_000)
        assert reasons(HealthSnapshot(NOW, cluster(tasks=(task,)), app(100))) == []

    def test_view_compaction_is_never_a_rebuild(self) -> None:
        task = ActiveTask(
            type="view_compaction",
            database="shards/e0000000-ffffffff/medic.1700000000",
            design_document="_design/medic-client",
            phase="ids",
            changes_done=347_604,
            total_changes=55_988_339,
        )
        assert reasons(HealthSnapshot(NOW, cluster(tasks=(task,)), app(100))) == []

    def test_database_compaction_is_never_a_rebuild(self) -> None:
        task = ActiveTask(
            type="database_compaction",
            database=SHARD,
            phase="document_copy",
            changes_done=10,
            total_changes=55_988_339,
        )
        assert reasons(HealthSnapshot(NOW, cluster(tasks=(task,)), app(100))) == []

    def test_unknown_task_is_never_a_rebuild(self) -> None:
        task = ActiveTask(
            type="reshard_job",
            database=SHARD,
            design_document="_design/medic",
            total_changes=55_988_339,
        )
        assert reasons(HealthSnapshot(NOW, cluster(tasks=(task,)), app(100))) == []

    def test_indexer_without_a_total_is_not_a_rebuild(self) -> None:
        task = ActiveTask(type="indexer", database=SHARD, design_document="_design/medic")
        assert reasons(HealthSnapshot(NOW, cluster(tasks=(task,)), app(100))) == []

    @pytest.mark.parametrize("value", [-1.0, 1.5])
    def test_thresholds_validate_error_rate(self, value: float) -> None:
        with pytest.raises(ValueError, match="max_error_rate"):
            HealthThresholds(1000, value, None, None, 10)


class TestActiveTask:
    @pytest.mark.parametrize(
        ("type_", "kind"),
        [
            ("indexer", TaskKind.INDEXER),
            ("search_indexer", TaskKind.SEARCH_INDEXER),
            ("view_compaction", TaskKind.VIEW_COMPACTION),
            ("database_compaction", TaskKind.DATABASE_COMPACTION),
            ("replication", TaskKind.REPLICATION),
            ("reshard_job", TaskKind.OTHER),
        ],
    )
    def test_kind_follows_the_reported_type(self, type_: str, kind: TaskKind) -> None:
        assert ActiveTask(type=type_, database=None).kind is kind

    def test_only_indexers_build_an_index(self) -> None:
        builders = {k for k in TaskKind if ActiveTask(type=k.value, database=None).builds_index}
        assert builders == {TaskKind.INDEXER, TaskKind.SEARCH_INDEXER}

    def test_compaction_kind(self) -> None:
        assert ActiveTask(type="view_compaction", database=None).compaction is CompactionKind.INDEX
        assert (
            ActiveTask(type="database_compaction", database=None).compaction
            is CompactionKind.DATABASE
        )
        assert ActiveTask(type="indexer", database=None).compaction is None

    def test_concerns_the_database_of_its_shard(self) -> None:
        assert indexer(SHARD).concerns("medic")
        assert not indexer(SHARD).concerns("medic-sentinel")
        assert not ActiveTask(type="replication", database=None).concerns("medic")

    def test_describe_names_what_was_seen(self) -> None:
        task = ActiveTask(
            type="view_compaction",
            database="shards/e0000000-ffffffff/medic.1700000000",
            design_document="_design/medic-client",
            phase="ids",
            progress=0,
            changes_done=347_604,
            total_changes=55_988_339,
        )
        assert task.describe() == (
            "view_compaction of _design/medic-client on shards/e0000000-ffffffff/medic.1700000000"
            ", phase ids, 347604/55988339 changes (0%)"
        )

    def test_describe_a_task_without_a_database(self) -> None:
        task = ActiveTask(type="replication", database=None, detail="source -> target")
        assert task.describe() == "replication, source -> target"

    def test_idle_time_is_measured_on_the_server_clock(self) -> None:
        reported = datetime(2026, 3, 1, 22, 0, tzinfo=UTC)
        task = ActiveTask(
            type="database_compaction",
            database=SHARD,
            updated_on=reported - timedelta(minutes=10),
            reported_at=reported,
        )
        assert task.idle_seconds == 600
        assert dataclasses.replace(task, reported_at=None).idle_seconds is None
        assert dataclasses.replace(task, updated_on=None).idle_seconds is None

    def test_an_update_after_the_server_answered_is_no_idle_time(self) -> None:
        reported = datetime(2026, 3, 1, 22, 0, tzinfo=UTC)
        task = ActiveTask(
            type="database_compaction",
            database=SHARD,
            updated_on=reported + timedelta(seconds=1),
            reported_at=reported,
        )
        assert task.idle_seconds == 0
