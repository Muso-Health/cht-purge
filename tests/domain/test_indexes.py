import pytest

from cht_purge.domain.identifiers import SequenceNumber
from cht_purge.domain.indexes import (
    CatchUpPolicy,
    DatabaseInfo,
    IndexKind,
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
