from typing import Any

import pytest

from cht_purge.domain.identifiers import SequenceNumber
from cht_purge.domain.indexes import (
    CatchUpPolicy,
    DatabaseInfo,
    ForcedUpdate,
    ForcedUpdateHistory,
    ForcedUpdatePolicy,
    ForcedUpdateResult,
    IndexKind,
    IndexLag,
    IndexState,
    PollSchedule,
    WatchedIndex,
    lag_of,
    laggards,
)

VIEW = WatchedIndex.view("medic")
NOUVEAU = WatchedIndex.nouveau("medic", "contacts")


def db(update_seq: int = 1000, purge_seq: int = 10) -> DatabaseInfo:
    return DatabaseInfo(
        doc_count=500,
        doc_del_count=5,
        update_seq=SequenceNumber.parse(f"{update_seq}-opaque"),
        purge_seq=SequenceNumber.parse(f"{purge_seq}-opaque"),
    )


class TestWatchedIndex:
    def test_labels(self) -> None:
        assert VIEW.label == "view:medic"
        assert NOUVEAU.label == "nouveau:medic/contacts"
        assert NOUVEAU.kind is IndexKind.NOUVEAU

    def test_rejects_design_prefix(self) -> None:
        with pytest.raises(ValueError, match="_design/"):
            WatchedIndex.view("_design/medic")

    def test_nouveau_requires_index_name(self) -> None:
        with pytest.raises(ValueError, match="index name"):
            WatchedIndex(IndexKind.NOUVEAU, "medic", None)


class TestLag:
    def test_view_lag_uses_updates_pending(self) -> None:
        lag = lag_of(IndexState(VIEW, updates_pending=3, update_seq=None, purge_seq=8), db())
        assert lag.pending_changes == 3
        assert lag.purge_seq_behind == 2

    def test_nouveau_lag_compares_update_sequences(self) -> None:
        lag = lag_of(IndexState(NOUVEAU, updates_pending=None, update_seq=990, purge_seq=10), db())
        assert lag.pending_changes == 10
        assert lag.purge_seq_behind == 0

    def test_lag_is_never_negative(self) -> None:
        lag = lag_of(IndexState(NOUVEAU, updates_pending=None, update_seq=2000, purge_seq=20), db())
        assert lag.pending_changes == 0
        assert lag.purge_seq_behind == 0

    def test_state_carries_optional_index_details(self) -> None:
        state = IndexState(VIEW, 0, None, 10, size_bytes=2048, updater_running=False)
        assert (state.size_bytes, state.updater_running) == (2048, False)

    def test_state_needs_a_way_to_compute_pending(self) -> None:
        with pytest.raises(ValueError, match="updates_pending or update_seq"):
            IndexState(NOUVEAU, updates_pending=None, update_seq=None, purge_seq=0)


class TestCatchUpPolicy:
    policy = CatchUpPolicy(tolerance=2, compare_purge_seq=True, rebuild_threshold=1000)

    def test_caught_up_within_tolerance_and_purge_seq_reached(self) -> None:
        lag = lag_of(IndexState(VIEW, 2, None, 10), db())
        assert self.policy.is_caught_up(lag)

    def test_not_caught_up_when_purge_seq_behind(self) -> None:
        lag = lag_of(IndexState(VIEW, 0, None, 9), db())
        assert not self.policy.is_caught_up(lag)

    def test_purge_seq_can_be_ignored(self) -> None:
        policy = CatchUpPolicy(tolerance=0, compare_purge_seq=False, rebuild_threshold=1000)
        assert policy.is_caught_up(lag_of(IndexState(VIEW, 0, None, 0), db()))

    def test_rebuild_alarm_above_threshold(self) -> None:
        assert self.policy.is_rebuild_alarm(lag_of(IndexState(VIEW, 1001, None, 10), db()))
        assert not self.policy.is_rebuild_alarm(lag_of(IndexState(VIEW, 1000, None, 10), db()))

    def test_laggards_lists_indexes_not_caught_up(self) -> None:
        lags = [
            lag_of(IndexState(VIEW, 0, None, 10), db()),
            lag_of(IndexState(NOUVEAU, None, 900, 10), db()),
        ]
        assert [lag.index for lag in laggards(lags, self.policy)] == [NOUVEAU]

    def test_rejects_negative_settings(self) -> None:
        with pytest.raises(ValueError, match="tolerance"):
            CatchUpPolicy(tolerance=-1, compare_purge_seq=True, rebuild_threshold=10)
        with pytest.raises(ValueError, match="rebuild_threshold"):
            CatchUpPolicy(tolerance=10, compare_purge_seq=True, rebuild_threshold=10)


class TestPollSchedule:
    def test_waits_grow_from_the_first_to_the_longest(self) -> None:
        schedule = PollSchedule(first_seconds=0.5, max_seconds=5.0, factor=2.0)
        assert [schedule.delay(n) for n in range(6)] == [0.5, 1.0, 2.0, 4.0, 5.0, 5.0]

    def test_a_fixed_interval(self) -> None:
        schedule = PollSchedule.fixed(5.0)
        assert {schedule.delay(n) for n in range(10)} == {5.0}

    @pytest.mark.parametrize(
        ("values", "message"),
        [
            ({"first_seconds": 0.05}, "at least 0.1"),
            ({"first_seconds": 6.0, "max_seconds": 5.0}, "max_seconds"),
            ({"factor": 0.9}, "factor"),
        ],
    )
    def test_rejects_schedules_that_would_flood_or_never_grow(
        self, values: dict[str, float], message: str
    ) -> None:
        with pytest.raises(ValueError, match=message):
            PollSchedule(**values)


SMS = WatchedIndex.view("medic-sms")
ON = ForcedUpdatePolicy(enabled=True)


def lag(
    index: WatchedIndex, pending: int = 1, purges: int = 0, compacting: bool = False
) -> IndexLag:
    return IndexLag(index, pending, purges, compacting)


class TestForcedUpdatePolicy:
    def test_off_by_default(self) -> None:
        assert ForcedUpdatePolicy() == ForcedUpdatePolicy(False, 5.0, 2, 20.0, 5, 5000)
        assert ForcedUpdatePolicy().choose([lag(VIEW)], 100.0, {}, ForcedUpdateHistory()) == ()

    def test_waits_before_forcing(self) -> None:
        assert ON.choose([lag(VIEW)], 4.9, {}, ForcedUpdateHistory()) == ()
        assert ON.choose([lag(VIEW)], 5.0, {}, ForcedUpdateHistory()) == (VIEW,)

    def test_the_most_behind_first_up_to_the_concurrency(self) -> None:
        behind = [lag(VIEW, 3), lag(NOUVEAU, 1, 500), lag(SMS, 4)]
        assert ON.choose(behind, 10.0, {}, ForcedUpdateHistory()) == (NOUVEAU, SMS)

    def test_an_index_with_too_much_pending_is_left_alone(self) -> None:
        behind = [lag(VIEW, 5001), lag(SMS, 5000)]
        assert ON.choose(behind, 10.0, {}, ForcedUpdateHistory()) == (SMS,)

    def test_an_index_being_compacted_is_left_alone(self) -> None:
        behind = [lag(VIEW, compacting=True), lag(SMS)]
        assert ON.choose(behind, 10.0, {}, ForcedUpdateHistory()) == (SMS,)

    def test_attempts_per_index_are_bounded(self) -> None:
        behind = [lag(VIEW), lag(SMS)]
        assert ON.choose(behind, 10.0, {VIEW: 5, SMS: 4}, ForcedUpdateHistory()) == (SMS,)

    @pytest.mark.parametrize(
        ("change", "message"),
        [
            ({"after_seconds": -1.0}, "after_seconds"),
            ({"concurrency": 0}, "concurrency"),
            ({"concurrency": 17}, "concurrency"),
            ({"timeout_seconds": 0.0}, "timeout_seconds"),
            ({"max_attempts": 0}, "max_attempts"),
            ({"max_pending_changes": 0}, "max_pending_changes"),
        ],
    )
    def test_invalid_values(self, change: dict[str, Any], message: str) -> None:
        with pytest.raises(ValueError, match=message):
            ForcedUpdatePolicy(**change)


class TestForcedUpdateHistory:
    @staticmethod
    def result(
        result: ForcedUpdateResult, index: WatchedIndex = VIEW, refused: bool = False
    ) -> ForcedUpdate:
        return ForcedUpdate(index, result, 1.0, "", refused)

    def test_three_failures_in_a_row_end_forcing_for_the_run(self) -> None:
        history = ForcedUpdateHistory()
        failed, timed_out = ForcedUpdateResult.FAILED, ForcedUpdateResult.TIMED_OUT
        history.record([self.result(failed), self.result(timed_out, SMS)])
        assert ON.choose([lag(VIEW)], 10.0, {}, history) == (VIEW,)
        history.record([self.result(failed)])
        assert history.disabled
        assert ON.choose([lag(VIEW), lag(SMS)], 10.0, {}, history) == ()
        history.record([self.result(ForcedUpdateResult.UPDATED)])
        assert history.disabled
        assert (history.attempts, history.timeouts) == (4, 1)

    def test_a_success_starts_the_count_again(self) -> None:
        history = ForcedUpdateHistory()
        failed, updated = ForcedUpdateResult.FAILED, ForcedUpdateResult.UPDATED
        history.record([self.result(r) for r in (failed, failed, updated, failed, failed)])
        assert not history.disabled

    def test_a_refused_index_is_left_alone_and_the_others_are_not(self) -> None:
        history = ForcedUpdateHistory()
        failed = ForcedUpdateResult.FAILED
        history.record([self.result(failed, refused=True)])
        assert history.refused == (VIEW,)
        assert ON.choose([lag(VIEW), lag(SMS)], 10.0, {}, history) == (SMS,)

    def test_refusals_do_not_count_as_failures_in_a_row(self) -> None:
        history = ForcedUpdateHistory()
        failed = ForcedUpdateResult.FAILED
        history.record([self.result(failed, i, True) for i in (VIEW, SMS, NOUVEAU)])
        assert not history.disabled


def test_the_lag_says_whether_the_index_is_being_compacted() -> None:
    assert lag_of(IndexState(VIEW, 1, None, 10, compacting=True), db()).compacting
    assert not lag_of(IndexState(VIEW, 1, None, 10), db()).compacting
