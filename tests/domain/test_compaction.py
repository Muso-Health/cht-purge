import dataclasses
from datetime import UTC, datetime, timedelta

import pytest

from cht_purge.domain.compaction import (
    CompactionAction,
    CompactionLog,
    CompactionPolicy,
    CompactionProgress,
    CompactionRule,
    CompactionSighting,
    CompactionWait,
    StallClock,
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


NOW = datetime(2026, 3, 1, 22, 0, tzinfo=UTC)


def suspended(idle: float, *, kind: str = "view_compaction", done: int = 400) -> ActiveTask:
    """A compaction as the server reported it ``idle`` seconds after its last update."""
    return ActiveTask(
        type=kind,
        database="shards/a/medic.1",
        design_document="_design/x" if kind == "view_compaction" else None,
        phase="ids",
        progress=done // 10,
        changes_done=done,
        total_changes=1000,
        updated_on=NOW - timedelta(seconds=idle),
        reported_at=NOW,
    )


def unclocked(done: int = 400) -> ActiveTask:
    """A compaction reported without the server's clock."""
    return dataclasses.replace(suspended(0, done=done), reported_at=None)


def watching(stalled_after: float = 600, index: float = 3600) -> CompactionWait:
    policy = CompactionPolicy(
        index=CompactionRule(CompactionAction.WAIT, index),
        database=CompactionRule(CompactionAction.WAIT, index),
        stalled_after_seconds=stalled_after,
    )
    return CompactionWait(policy, "medic")


class TestStalledAfter:
    def test_ten_minutes_is_the_default(self) -> None:
        assert CompactionPolicy().stalled_after_seconds == 600

    @pytest.mark.parametrize("seconds", [0, -1])
    def test_must_be_positive(self, seconds: float) -> None:
        with pytest.raises(ValueError, match="stalled_after_seconds"):
            CompactionPolicy(stalled_after_seconds=seconds)


class TestStalledByServerClock:
    def test_a_compaction_without_progress_for_long_enough_lets_the_batch_go(self) -> None:
        waiting = watching()
        assert waiting.read((suspended(600),), 0) is WaitVerdict.GO
        assert waiting.blocking == ()
        (stalled,) = waiting.stalled
        assert stalled.task == suspended(600)
        assert stalled.stalled_seconds == 600
        assert stalled.measured_by is StallClock.SERVER

    def test_a_compaction_updated_recently_still_holds(self) -> None:
        waiting = watching()
        assert waiting.read((suspended(599),), 0) is WaitVerdict.HOLD
        assert waiting.blocking == (suspended(599),)
        assert waiting.stalled == ()

    def test_a_stalled_compaction_that_moves_again_holds_the_next_check(self) -> None:
        waiting = watching()
        assert waiting.read((suspended(7200),), 0) is WaitVerdict.GO
        assert waiting.read((suspended(5, done=410),), 30) is WaitVerdict.HOLD
        assert waiting.stalled == ()

    def test_only_the_progressing_compaction_holds(self) -> None:
        waiting = watching()
        busy = suspended(1, kind="database_compaction")
        assert waiting.read((suspended(7200), busy), 0) is WaitVerdict.HOLD
        assert waiting.blocking == (busy,)
        assert [s.task for s in waiting.stalled] == [suspended(7200)]

    def test_a_held_wait_ends_when_what_holds_it_stalls(self) -> None:
        waiting = watching(stalled_after=60)
        assert waiting.read((suspended(0),), 0) is WaitVerdict.HOLD
        for at in (30, 60):
            assert waiting.read((suspended(at + 30),), at) is WaitVerdict.HOLD
        assert waiting.read((suspended(120),), 90) is WaitVerdict.GO

    def test_compactions_the_policy_ignores_are_never_called_stalled(self) -> None:
        policy = CompactionPolicy(database=CompactionRule(CompactionAction.WAIT, 60))
        waiting = CompactionWait(policy, "medic")
        assert waiting.read((suspended(7200),), 0) is WaitVerdict.GO
        assert waiting.stalled == ()

    def test_unreadable_tasks_still_hold(self) -> None:
        waiting = watching()
        waiting.read((suspended(7200),), 0)
        assert waiting.read(None, 30) is WaitVerdict.HOLD
        assert waiting.stalled == ()

    def test_describe(self) -> None:
        waiting = watching()
        waiting.read((suspended(7200),), 0)
        assert waiting.stalled[0].describe() == (
            "index compaction of _design/x on shards/a/medic.1, phase ids, 400/1000 (40%), "
            "no progress for 7200s"
        )


class TestStalledBySuccessiveReadings:
    def test_a_compaction_first_seen_holds_until_it_has_not_moved_for_long_enough(self) -> None:
        waiting = watching()
        assert waiting.read((unclocked(),), 0) is WaitVerdict.HOLD
        assert waiting.read((unclocked(),), 599) is WaitVerdict.HOLD
        assert waiting.read((unclocked(),), 600) is WaitVerdict.HOLD
        (stalled,) = waiting.stalled
        assert (stalled.stalled_seconds, stalled.measured_by) == (600, StallClock.READINGS)
        assert waiting.read((unclocked(),), 630) is WaitVerdict.HOLD
        assert waiting.read((unclocked(),), 660) is WaitVerdict.GO

    def test_progress_restarts_the_count(self) -> None:
        waiting = watching()
        waiting.read((unclocked(400),), 0)
        assert waiting.read((unclocked(401),), 500) is WaitVerdict.HOLD
        assert waiting.read((unclocked(401),), 1000) is WaitVerdict.HOLD
        assert waiting.stalled == ()
        waiting.read((unclocked(401),), 1100)
        assert len(waiting.stalled) == 1

    def test_a_new_update_time_is_progress(self) -> None:
        waiting = watching()
        task = unclocked()
        waiting.read((task,), 0)
        later = dataclasses.replace(task, updated_on=NOW + timedelta(seconds=1))
        waiting.read((later,), 600)
        assert waiting.stalled == ()

    def test_readings_are_shared_across_the_waits_of_a_run(self) -> None:
        policy = CompactionPolicy(
            index=CompactionRule(CompactionAction.WAIT, 3600), clear_readings=1
        )
        progress = CompactionProgress(policy.stalled_after_seconds)
        first = CompactionWait(policy, "medic", progress)
        first.read((unclocked(),), 0)
        second = CompactionWait(policy, "medic", progress)
        assert second.read((unclocked(),), 600) is WaitVerdict.GO

    def test_a_compaction_that_disappears_is_forgotten(self) -> None:
        waiting = watching()
        waiting.read((unclocked(),), 0)
        waiting.read((), 300)
        waiting.read((unclocked(),), 600)
        assert waiting.stalled == ()


class TestStalledSightings:
    def test_a_sighting_keeps_the_longest_time_it_was_ignored_as_stalled(self) -> None:
        log = CompactionLog("medic")
        waiting = watching()
        waiting.read((suspended(7200),), 0)
        log.observe(T0, (suspended(7200),), waiting.stalled)
        log.observe(T0 + timedelta(minutes=1), (suspended(30),))
        (sighting,) = log.sightings
        assert sighting.stalled_seconds == 7200
        assert sighting.describe().endswith(", ignored as stalled after 7200s without progress")

    def test_a_progressing_compaction_was_never_stalled(self) -> None:
        log = CompactionLog("medic")
        log.observe(T0, (suspended(30),))
        assert log.sightings[0].stalled_seconds is None
