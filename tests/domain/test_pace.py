from datetime import UTC, time

import pytest

from cht_purge.domain.batch import BatchSize
from cht_purge.domain.pace import Pace, PaceOverride
from cht_purge.domain.schedule import Schedule, TimeRange, Weekday, Window

BASE = Pace(BatchSize(100), 10.0, 8)


class TestPaceOverride:
    def test_replaces_only_what_is_given(self) -> None:
        assert PaceOverride(batch_size=500).apply(BASE) == Pace(BatchSize(500), 10.0, 8)
        assert PaceOverride(pause_seconds=0).apply(BASE) == Pace(BatchSize(100), 0.0, 8)
        assert PaceOverride(fetch_concurrency=16).apply(BASE) == Pace(BatchSize(100), 10.0, 16)

    def test_nothing_given_is_no_override(self) -> None:
        assert PaceOverride().empty
        assert not PaceOverride(batch_size=1).empty
        assert PaceOverride().apply(BASE) == BASE

    @pytest.mark.parametrize(
        ("override", "message"),
        [
            ({"batch_size": 0}, "batch size must be between 1 and 1000"),
            ({"batch_size": 1001}, "batch size must be between 1 and 1000"),
            ({"pause_seconds": -1}, "pause_seconds must not be negative"),
            ({"fetch_concurrency": 0}, "fetch_concurrency must be between 1 and 32"),
            ({"fetch_concurrency": 33}, "fetch_concurrency must be between 1 and 32"),
        ],
    )
    def test_the_same_limits_as_the_configuration(
        self, override: dict[str, float], message: str
    ) -> None:
        with pytest.raises(ValueError, match=message):
            PaceOverride(**override)  # type: ignore[arg-type]

    def test_names_what_was_given(self) -> None:
        assert PaceOverride(batch_size=5, fetch_concurrency=2).given == (
            "batch_size",
            "fetch_concurrency",
        )

    def test_applies_to_every_window_of_a_schedule(self) -> None:
        night = Window("night", frozenset({Weekday.MONDAY}), TimeRange(time(20), time(6)), BASE)
        slow = Window(
            "day",
            frozenset({Weekday.TUESDAY}),
            TimeRange(time(8), time(9)),
            Pace(BatchSize(10), 60),
        )
        schedule = Schedule(UTC, (night, slow))
        changed = schedule.paced(PaceOverride(batch_size=300))
        assert [w.pace.batch_size.value for w in changed.windows] == [300, 300]
        assert [w.pace.pause_seconds for w in changed.windows] == [10.0, 60]
        assert changed.zone is UTC
