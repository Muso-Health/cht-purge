from datetime import UTC, datetime, timedelta

import pytest

from cht_purge.domain.compaction import (
    CompactionAction,
    CompactionLog,
    CompactionPolicy,
    CompactionRule,
    CompactionSighting,
    CompactionWait,
    WaitVerdict,
)
from cht_purge.domain.health import ActiveTask, CompactionKind

T0 = datetime(2026, 3, 1, 9, 0, tzinfo=UTC)
SHARD = "shards/e0000000-ffffffff/medic.1700000000"


def view_compaction(done: int = 10, *, shard: str = SHARD, phase: str = "ids") -> ActiveTask:
    return ActiveTask(
        type="view_compaction",
        database=shard,
        design_document="_design/medic-client",
        phase=phase,
        progress=done * 100 // 1000,
        changes_done=done,
        total_changes=1000,
    )


def database_compaction(*, shard: str = SHARD) -> ActiveTask:
    return ActiveTask(
        type="database_compaction",
        database=shard,
        phase="document_copy",
        progress=5,
        changes_done=50,
        total_changes=1000,
    )


INDEXER = ActiveTask("indexer", SHARD, "_design/medic", total_changes=5)


class TestCompactionRule:
    def test_continue_is_the_default(self) -> None:
        policy = CompactionPolicy()
        assert policy.index.action is CompactionAction.CONTINUE
        assert policy.database.action is CompactionAction.CONTINUE
        assert not policy.waits

    def test_max_wait_must_be_positive(self) -> None:
        with pytest.raises(ValueError, match="max_wait_seconds"):
            CompactionRule(CompactionAction.WAIT, 0)

    def test_poll_interval_must_be_positive(self) -> None:
        with pytest.raises(ValueError, match="poll_seconds"):
            CompactionPolicy(poll_seconds=0)


class TestBlocking:
    def test_continue_blocks_nothing(self) -> None:
        tasks = (view_compaction(), database_compaction())
        assert CompactionPolicy().blocking(tasks, "medic") == ()

    def test_wait_for_index_compaction_only(self) -> None:
        policy = CompactionPolicy(index=CompactionRule(CompactionAction.WAIT, 60))
        assert policy.waits
        tasks = (view_compaction(), database_compaction(), INDEXER)
        assert policy.blocking(tasks, "medic") == (tasks[0],)

    def test_wait_for_database_compaction_only(self) -> None:
        policy = CompactionPolicy(database=CompactionRule(CompactionAction.WAIT, 60))
        tasks = (view_compaction(), database_compaction())
        assert policy.blocking(tasks, "medic") == (tasks[1],)

    def test_compactions_of_other_databases_never_block(self) -> None:
        policy = CompactionPolicy(
            index=CompactionRule(CompactionAction.WAIT, 60),
            database=CompactionRule(CompactionAction.WAIT, 60),
        )
        other = "shards/00000000-1fffffff/medic-sentinel.1700000000"
        tasks = (view_compaction(shard=other), database_compaction(shard=other))
        assert policy.blocking(tasks, "medic") == ()


class TestCompactionLog:
    def test_records_compactions_of_the_database_only(self) -> None:
        log = CompactionLog("medic")
        other = "shards/00000000-1fffffff/medic-sentinel.1700000000"
        log.observe(T0, (view_compaction(), INDEXER, database_compaction(shard=other)))
        (sighting,) = log.sightings
        assert sighting == CompactionSighting(
            kind=CompactionKind.INDEX,
            shard=SHARD,
            design_document="_design/medic-client",
            first_seen=T0,
            last_seen=T0,
            phase="ids",
            progress=1,
            changes_done=10,
            total_changes=1000,
        )

    def test_a_compaction_seen_again_keeps_its_first_sighting_and_latest_progress(self) -> None:
        log = CompactionLog("medic")
        log.observe(T0, (view_compaction(10),))
        log.observe(T0 + timedelta(minutes=5), (view_compaction(500, phase="view"),))
        (sighting,) = log.sightings
        assert (sighting.first_seen, sighting.last_seen) == (T0, T0 + timedelta(minutes=5))
        assert (sighting.changes_done, sighting.phase, sighting.progress) == (500, "view", 50)
        assert sighting.seconds_seen == 300

    def test_each_shard_and_kind_is_a_separate_compaction(self) -> None:
        log = CompactionLog("medic")
        second = "shards/00000000-1fffffff/medic.1700000000"
        log.observe(T0, (view_compaction(), view_compaction(shard=second), database_compaction()))
        assert [(s.kind, s.shard) for s in log.sightings] == [
            (CompactionKind.INDEX, SHARD),
            (CompactionKind.INDEX, second),
            (CompactionKind.DATABASE, SHARD),
        ]

    def test_current_is_what_the_latest_observation_saw(self) -> None:
        log = CompactionLog("medic")
        log.observe(T0, (view_compaction(), database_compaction()))
        assert len(log.current) == 2
        log.observe(T0 + timedelta(minutes=1), (database_compaction(),))
        assert [s.kind for s in log.current] == [CompactionKind.DATABASE]
        assert len(log.sightings) == 2
        log.observe(T0 + timedelta(minutes=2), ())
        assert not log.current

    def test_restored_sightings_continue(self) -> None:
        earlier = CompactionLog("medic")
        earlier.observe(T0, (view_compaction(),))
        log = CompactionLog("medic", earlier.sightings)
        log.observe(T0 + timedelta(minutes=1), (view_compaction(20),))
        (sighting,) = log.sightings
        assert sighting.first_seen == T0


class TestDescribe:
    def test_index_compaction(self) -> None:
        log = CompactionLog("medic")
        log.observe(T0, (view_compaction(),))
        assert log.sightings[0].describe() == (
            "index compaction of _design/medic-client on " + SHARD + ", phase ids, 10/1000 (1%)"
        )

    def test_database_compaction(self) -> None:
        log = CompactionLog("medic")
        log.observe(T0, (database_compaction(),))
        assert log.sightings[0].describe() == (
            "database compaction on " + SHARD + ", phase document_copy, 50/1000 (5%)"
        )


VIEW_TASK = ActiveTask(
    type="view_compaction", database="shards/a/medic.1", design_document="_design/x"
)
DATABASE_TASK = ActiveTask(type="database_compaction", database="shards/a/medic.1")


def wait(index: float = 100, database: float = 1000, clear_readings: int = 3) -> CompactionWait:
    policy = CompactionPolicy(
        index=CompactionRule(CompactionAction.WAIT, index),
        database=CompactionRule(CompactionAction.WAIT, database),
        clear_readings=clear_readings,
    )
    return CompactionWait(policy, "medic")


class TestCompactionWait:
    def test_clear_readings_must_be_positive(self) -> None:
        with pytest.raises(ValueError, match="clear_readings"):
            CompactionPolicy(clear_readings=0)

    def test_nothing_running_never_holds(self) -> None:
        waiting = wait()
        assert waiting.read((), 0) is WaitVerdict.GO
        assert not waiting.held

    def test_goes_on_after_consecutive_clear_readings_only(self) -> None:
        waiting = wait()
        readings = [(VIEW_TASK,), (), (), (VIEW_TASK,), (), None, (), ()]
        for at, tasks in enumerate(readings):
            assert waiting.read(tasks, at) is WaitVerdict.HOLD
        assert waiting.read((), 9) is WaitVerdict.GO
        assert waiting.held
        assert waiting.readings == 9

    def test_one_clear_reading_can_be_enough(self) -> None:
        waiting = wait(clear_readings=1)
        waiting.read((VIEW_TASK,), 0)
        assert waiting.read((), 30) is WaitVerdict.GO

    def test_exceeded_names_the_compaction(self) -> None:
        waiting = wait()
        waiting.read((VIEW_TASK,), 0)
        assert waiting.read((VIEW_TASK,), 99) is WaitVerdict.HOLD
        assert waiting.read((VIEW_TASK,), 100) is WaitVerdict.EXCEEDED
        assert waiting.exceeded_detail == (
            "index compaction of _design/x on shards/a/medic.1 still running after waiting 100s"
        )

    def test_a_kind_is_timed_from_when_it_was_first_seen(self) -> None:
        waiting = wait()
        waiting.read((DATABASE_TASK,), 0)
        assert waiting.read((VIEW_TASK,), 500) is WaitVerdict.HOLD
        assert waiting.read((VIEW_TASK,), 600) is WaitVerdict.EXCEEDED

    def test_unreadable_tasks_count_as_what_was_last_seen(self) -> None:
        waiting = wait()
        waiting.read((VIEW_TASK,), 0)
        assert waiting.read(None, 99) is WaitVerdict.HOLD
        assert waiting.read(None, 100) is WaitVerdict.EXCEEDED
        assert waiting.exceeded_detail == (
            "the running tasks were still unreadable after waiting 100s"
        )

    def test_tasks_never_read_wait_as_long_as_the_longest_rule(self) -> None:
        waiting = wait()
        assert waiting.read(None, 0) is WaitVerdict.HOLD
        assert waiting.read(None, 999) is WaitVerdict.HOLD
        assert waiting.read(None, 1000) is WaitVerdict.EXCEEDED

    def test_time_spent_unreadable_counts_for_a_compaction_seen_later(self) -> None:
        waiting = wait()
        waiting.read(None, 0)
        assert waiting.read((VIEW_TASK,), 100) is WaitVerdict.EXCEEDED

    def test_a_kind_the_policy_ignores_sets_no_limit(self) -> None:
        policy = CompactionPolicy(
            index=CompactionRule(CompactionAction.WAIT, 60),
            database=CompactionRule(CompactionAction.CONTINUE, 9999),
        )
        waiting = CompactionWait(policy, "medic")
        waiting.read(None, 0)
        assert waiting.read(None, 60) is WaitVerdict.EXCEEDED
