"""Forced index updates during the wait for the indexes, through whole runs."""

import dataclasses
from collections.abc import Sequence
from typing import Any

import pytest

from cht_purge.application.ports import UnexpectedResponseError
from cht_purge.application.use_cases import RunReport
from cht_purge.domain.identifiers import DocumentId
from cht_purge.domain.indexes import (
    ForcedUpdate,
    ForcedUpdatePolicy,
    ForcedUpdateResult,
    IndexState,
    WatchedIndex,
)
from cht_purge.domain.run import RunMode
from cht_purge.domain.stop import StopReason

from .world import NOUVEAU, VIEW, World, eligible, settings

UPDATED, TIMED_OUT, FAILED = (
    ForcedUpdateResult.UPDATED,
    ForcedUpdateResult.TIMED_OUT,
    ForcedUpdateResult.FAILED,
)


def stuck_world(**policy: Any) -> World:
    """Indexes that never catch up by themselves."""
    forced = ForcedUpdatePolicy(**{"enabled": True, **policy})
    world = World(config=settings(forced_update=forced))
    world.monitor.polls_to_catch_up = None
    return world


def one_batch(world: World, mode: RunMode = RunMode.EXECUTE) -> RunReport:
    return world.runner().execute(mode, max_batches=1)


def fail(index: WatchedIndex, result: ForcedUpdateResult, refused: bool = False) -> ForcedUpdate:
    return ForcedUpdate(index, result, 0.0, "why", refused)


def test_a_stuck_index_catches_up_once_forced() -> None:
    world = stuck_world()
    world.updater.seconds = 1.5
    report = one_batch(world)
    assert report.stop is not None
    assert report.stop.reason is StopReason.MAX_BATCHES_REACHED
    assert world.updater.calls == [((VIEW, NOUVEAU), 20.0)]
    for index in report.records[0].catch_up:
        assert (index.caught_up, index.seconds) == (True, 6.5)
        assert (index.forced_attempts, index.forced_result) == (1, UPDATED)
        assert index.forced_seconds == 1.5
        assert index.initial_purge_seq_behind == 1
    totals = report.forced_updates
    assert (totals.enabled, totals.batches, totals.attempts, totals.timeouts) == (True, 1, 2, 0)


def test_off_nothing_is_forced() -> None:
    world = stuck_world(enabled=False)
    report = one_batch(world)
    assert world.updater.calls == []
    assert report.stop is not None
    assert report.stop.reason is StopReason.INDEX_CATCH_UP_TIMEOUT
    assert report.records[0].catch_up[0].forced_attempts == 0
    assert report.records[0].catch_up[0].forced_result is None
    assert not report.forced_updates.enabled


def test_an_index_that_catches_up_by_itself_is_not_forced() -> None:
    world = stuck_world(after_seconds=10)
    world.monitor.polls_to_catch_up = 1
    one_batch(world)
    assert world.updater.calls == []


def test_a_dry_run_never_forces() -> None:
    world = stuck_world()
    world.store.write(eligible("new"))
    report = one_batch(world, RunMode.DRY_RUN)
    assert world.updater.calls == []
    assert not report.forced_updates.enabled


def test_the_wait_before_a_purge_forces_too_and_both_are_counted() -> None:
    world = stuck_world()
    world.store.write(eligible("new"))
    report = one_batch(world)
    assert len(world.updater.calls) == 2
    assert [c.forced_attempts for c in report.records[0].catch_up] == [2, 2]
    assert (report.forced_updates.batches, report.forced_updates.attempts) == (1, 4)


def test_one_at_a_time_the_other_index_follows_without_a_pause() -> None:
    world = stuck_world(concurrency=1)
    one_batch(world)
    assert [indexes for indexes, _ in world.updater.calls] == [(VIEW,), (NOUVEAU,)]
    assert world.clock.sleeps.count(5.0) == 1


def test_a_write_after_a_forced_update_is_forced_again_after_a_pause() -> None:
    world = stuck_world()
    writes = iter(["later"])

    def write_once() -> None:
        for name in writes:
            world.store.write(eligible(name))

    world.updater.after_update = write_once
    report = one_batch(world)
    assert len(world.updater.calls) == 2
    assert world.clock.sleeps.count(5.0) == 2
    assert [c.forced_attempts for c in report.records[0].catch_up] == [2, 2]


def test_only_the_observation_says_an_index_has_caught_up() -> None:
    world = stuck_world(max_attempts=2)
    world.updater.results[VIEW] = [fail(VIEW, UPDATED)] * 2
    report = one_batch(world)
    assert report.stop is not None
    assert report.stop.reason is StopReason.INDEX_CATCH_UP_TIMEOUT
    view, nouveau = report.records[0].catch_up
    assert (view.caught_up, view.forced_attempts, view.forced_result) == (False, 2, UPDATED)
    assert nouveau.caught_up


@pytest.mark.parametrize("result", [FAILED, TIMED_OUT])
def test_a_failure_is_recorded_and_the_wait_goes_on(result: ForcedUpdateResult) -> None:
    world = stuck_world(concurrency=1)
    world.updater.results[VIEW] = [fail(VIEW, result)]
    report = one_batch(world)
    assert report.stop is not None
    assert report.stop.reason is StopReason.MAX_BATCHES_REACHED
    assert report.records[0].catch_up[0].forced_attempts == 2
    assert report.forced_updates.timeouts == (result is TIMED_OUT)


def test_the_last_failure_is_kept_with_its_reason() -> None:
    world = stuck_world(max_attempts=1)
    world.updater.results[VIEW] = [fail(VIEW, FAILED)]
    view = one_batch(world).records[0].catch_up[0]
    assert (view.forced_result, view.forced_detail) == (FAILED, "why")


def test_three_failures_in_a_row_stop_forcing_for_the_whole_run() -> None:
    world = stuck_world(concurrency=1)
    world.updater.results[VIEW] = [fail(VIEW, TIMED_OUT)] * 9
    world.updater.results[NOUVEAU] = [fail(NOUVEAU, FAILED)] * 9
    original = world.monitor.observe

    def observe(indexes: Sequence[WatchedIndex]) -> tuple[IndexState, ...]:
        """After 40 s the server catches up by itself."""
        if world.clock.monotonic() % 100 >= 40:
            for index in indexes:
                world.monitor.bring_up_to_date(index)
        return original(indexes)

    world.monitor.observe = observe  # type: ignore[method-assign]
    report = world.runner().execute(RunMode.EXECUTE, max_batches=3)
    assert report.stop is not None
    assert report.stop.reason is StopReason.MAX_BATCHES_REACHED
    assert len(world.updater.calls) == 3
    totals = report.forced_updates
    assert (totals.disabled, totals.batches, totals.attempts) == (True, 1, 3)

    world.runner().execute(RunMode.EXECUTE, max_batches=1)
    assert len(world.updater.calls) == 3, "nothing was left to force"


def test_a_refused_index_is_left_to_the_server_and_the_others_are_forced() -> None:
    world = stuck_world()
    world.updater.results[VIEW] = [fail(VIEW, FAILED, refused=True)]
    report = one_batch(world)
    assert world.updater.calls == [((VIEW, NOUVEAU), 20.0)]
    assert report.forced_updates.refused == (VIEW,)
    assert [c.caught_up for c in report.records[0].catch_up] == [False, True]


def test_an_index_being_compacted_is_never_forced() -> None:
    world = stuck_world()
    original = world.monitor.observe

    def observe(indexes: Sequence[WatchedIndex]) -> tuple[IndexState, ...]:
        return tuple(dataclasses.replace(s, compacting=s.index == VIEW) for s in original(indexes))

    world.monitor.observe = observe  # type: ignore[method-assign]
    one_batch(world)
    assert world.updater.calls == [((NOUVEAU,), 20.0)]


def test_the_rebuild_alarm_comes_first() -> None:
    world = stuck_world(after_seconds=0)

    def lose_the_index(_: object) -> None:
        world.monitor.pending[VIEW] = 5000

    world.store.before_purge = lose_the_index
    report = one_batch(world)
    assert report.stop is not None
    assert report.stop.reason is StopReason.INDEX_REBUILD_ALARM
    assert world.updater.calls == []


def test_a_forced_update_gets_no_more_time_than_the_wait_has_left() -> None:
    world = stuck_world(after_seconds=50, concurrency=1)
    one_batch(world)
    assert [timeout for _, timeout in world.updater.calls] == [10.0, 10.0]


def test_a_batch_that_fails_after_forcing_still_counts_as_forced() -> None:
    world = stuck_world()

    def break_the_server() -> None:
        world.store.info_error = UnexpectedResponseError("HTTP 500")

    world.updater.after_update = break_the_server
    report = one_batch(world)
    assert report.stop is not None
    assert report.stop.reason is StopReason.UNEXPECTED_RESPONSE
    assert (report.forced_updates.batches, report.forced_updates.attempts) == (1, 2)
    assert DocumentId("a") not in world.store.document_ids()
