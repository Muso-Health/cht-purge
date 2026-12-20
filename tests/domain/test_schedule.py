from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

import pytest

from cht_purge.domain.batch import BatchSize
from cht_purge.domain.pace import Pace
from cht_purge.domain.schedule import (
    DateExclusion,
    DateRangeExclusion,
    Proceed,
    RecurringExclusion,
    Schedule,
    TimeRange,
    WaitUntil,
    Weekday,
    WhenClosed,
    Window,
    WindowSpan,
    gate,
)
from cht_purge.domain.stop import Stop, StopReason

PARIS = ZoneInfo("Europe/Paris")
NIGHT_PACE = Pace(BatchSize(100), 10.0, 4)
DAY_PACE = Pace(BatchSize(20), 60.0, 1)
DEFAULT_PACE = Pace(BatchSize(50), 30.0, 1)
WEEKDAYS = frozenset(Weekday(d) for d in range(5))
WEEKEND = frozenset({Weekday.SATURDAY, Weekday.SUNDAY})

NIGHT = Window("night", WEEKDAYS, TimeRange(time(22), time(6)), NIGHT_PACE)
WEEKEND_DAY = Window("weekend", WEEKEND, TimeRange(time(8), time(18)), DAY_PACE)


def paris(year: int, month: int, day: int, hour: int = 0, minute: int = 0) -> datetime:
    return datetime(year, month, day, hour, minute, tzinfo=PARIS)


def schedule(*exclusions: object, windows: tuple[Window, ...] = (NIGHT, WEEKEND_DAY)) -> Schedule:
    return Schedule(PARIS, windows, tuple(exclusions))  # type: ignore[arg-type]


class TestTimeRange:
    def test_same_day_and_overnight(self) -> None:
        assert not TimeRange(time(8), time(18)).overnight
        assert TimeRange(time(22), time(6)).overnight

    def test_equal_bounds_mean_the_whole_day(self) -> None:
        assert TimeRange(time(0), time(0)).overnight

    def test_parses_text(self) -> None:
        assert TimeRange.parse("22:00-06:30") == TimeRange(time(22), time(6, 30))
        with pytest.raises(ValueError, match="HH:MM-HH:MM"):
            TimeRange.parse("22h-6h")


class TestWindow:
    def test_needs_a_name_and_days(self) -> None:
        with pytest.raises(ValueError, match="name"):
            Window("", WEEKDAYS, TimeRange(time(1), time(2)), DAY_PACE)
        with pytest.raises(ValueError, match="day"):
            Window("w", frozenset(), TimeRange(time(1), time(2)), DAY_PACE)


class TestScheduleState:
    def test_open_inside_a_window(self) -> None:
        state = schedule().at(paris(2026, 3, 3, 23))
        assert state.open
        assert state.window == NIGHT
        assert state.closes_at == paris(2026, 3, 4, 6)

    def test_overnight_window_belongs_to_the_day_it_starts(self) -> None:
        assert schedule().at(paris(2026, 3, 3, 5)).open  # Tuesday, from Monday 22:00
        state = schedule().at(paris(2026, 3, 7, 5))  # Saturday, from Friday 22:00
        assert state.open
        assert state.window == NIGHT
        assert not schedule().at(paris(2026, 3, 2, 5)).open  # Monday, Sunday has no night

    def test_closed_reports_next_opening(self) -> None:
        state = schedule().at(paris(2026, 3, 3, 12))
        assert not state.open
        assert state.window is None
        assert state.closes_at is None
        assert state.next_opens_at == paris(2026, 3, 3, 22)

    def test_end_is_exclusive(self) -> None:
        assert not schedule().at(paris(2026, 3, 4, 6)).open
        assert schedule().at(paris(2026, 3, 4, 5, 59)).open

    def test_first_window_wins_on_overlap(self) -> None:
        late = Window("late", WEEKDAYS, TimeRange(time(23), time(23, 30)), DAY_PACE)
        state = schedule(windows=(late, NIGHT)).at(paris(2026, 3, 3, 23, 10))
        assert state.window == late
        assert state.closes_at == paris(2026, 3, 3, 23, 30)

    def test_compares_in_the_schedule_time_zone(self) -> None:
        moment = datetime(2026, 3, 3, 21, 30, tzinfo=UTC)  # 22:30 in Paris
        assert schedule().at(moment).open

    def test_daylight_saving_change(self) -> None:
        summer = schedule().at(paris(2026, 3, 30, 12))  # Monday after the change
        assert summer.next_opens_at == paris(2026, 3, 30, 22)
        assert summer.next_opens_at is not None
        assert summer.next_opens_at.utcoffset() == timedelta(hours=2)

    def test_naive_moments_are_refused(self) -> None:
        with pytest.raises(ValueError, match="time zone"):
            schedule().at(datetime(2026, 3, 3, 23))

    def test_never_opens_without_windows(self) -> None:
        state = schedule(windows=()).at(paris(2026, 3, 3, 23))
        assert not state.open
        assert state.next_opens_at is None


class TestExclusions:
    def test_specific_date_overrides_windows(self) -> None:
        excluded = schedule(DateExclusion(date(2026, 3, 3)))
        assert not excluded.at(paris(2026, 3, 3, 23)).open
        assert excluded.at(paris(2026, 3, 4, 1)).open
        state = excluded.at(paris(2026, 3, 3, 23))
        assert state.next_opens_at == paris(2026, 3, 4)

    def test_open_window_closes_where_an_exclusion_starts(self) -> None:
        state = schedule(DateExclusion(date(2026, 3, 4))).at(paris(2026, 3, 3, 23))
        assert state.open
        assert state.closes_at == paris(2026, 3, 4)

    def test_date_range_is_inclusive(self) -> None:
        holidays = schedule(DateRangeExclusion(date(2026, 12, 24), date(2026, 12, 26)))
        assert not holidays.at(paris(2026, 12, 24, 23)).open
        assert not holidays.at(paris(2026, 12, 26, 12)).open
        assert holidays.at(paris(2026, 12, 23, 23)).closes_at == paris(2026, 12, 24)
        assert holidays.at(paris(2026, 12, 24, 23)).next_opens_at == paris(2026, 12, 27, 8)

    def test_a_recurring_slot_runs_into_the_next_day(self) -> None:
        always = Window("always", frozenset(Weekday), TimeRange(time(0), time(0)), DAY_PACE)
        server_purge = RecurringExclusion(
            frozenset({Weekday.SATURDAY}), TimeRange(time(22), time(14))
        )
        weekly = schedule(server_purge, windows=(always,))
        assert weekly.at(paris(2026, 3, 7, 21, 59)).closes_at == paris(2026, 3, 7, 22)
        assert not weekly.at(paris(2026, 3, 7, 23)).open
        assert not weekly.at(paris(2026, 3, 8, 13, 59)).open
        assert weekly.at(paris(2026, 3, 8, 10)).next_opens_at == paris(2026, 3, 8, 14)
        assert weekly.at(paris(2026, 3, 8, 14)).open

    def test_date_range_order(self) -> None:
        with pytest.raises(ValueError, match="before"):
            DateRangeExclusion(date(2026, 12, 26), date(2026, 12, 24))

    def test_recurring_slot(self) -> None:
        backups = schedule(RecurringExclusion(WEEKDAYS, TimeRange(time(1), time(2))))
        assert not backups.at(paris(2026, 3, 3, 1, 30)).open
        state = backups.at(paris(2026, 3, 3, 0, 30))
        assert state.open
        assert state.closes_at == paris(2026, 3, 3, 1)
        assert backups.at(paris(2026, 3, 3, 1, 30)).next_opens_at == paris(2026, 3, 3, 2)


class TestGate:
    def test_without_schedule_always_proceeds_at_the_default_pace(self) -> None:
        decision = gate(
            None, DEFAULT_PACE, paris(2026, 3, 3, 12), deadline=None, when_closed=WhenClosed.STOP
        )
        assert decision == Proceed(DEFAULT_PACE, None)

    def test_open_window_sets_the_pace(self) -> None:
        decision = gate(
            schedule(), DEFAULT_PACE, paris(2026, 3, 3, 23), None, when_closed=WhenClosed.STOP
        )
        assert decision == Proceed(NIGHT_PACE, "night")

    def test_closed_window_stops_normally(self) -> None:
        decision = gate(
            schedule(), DEFAULT_PACE, paris(2026, 3, 3, 12), None, when_closed=WhenClosed.STOP
        )
        assert isinstance(decision, Stop)
        assert decision.reason is StopReason.WINDOW_CLOSED
        assert not decision.reason.is_alert
        assert "2026-03-03T22:00" in decision.detail

    def test_closed_window_waits_when_asked(self) -> None:
        decision = gate(
            schedule(), DEFAULT_PACE, paris(2026, 3, 3, 12), None, when_closed=WhenClosed.WAIT
        )
        assert decision == WaitUntil(paris(2026, 3, 3, 22))

    def test_waiting_never_passes_the_deadline(self) -> None:
        decision = gate(
            schedule(),
            DEFAULT_PACE,
            paris(2026, 3, 3, 12),
            deadline=paris(2026, 3, 3, 20),
            when_closed=WhenClosed.WAIT,
        )
        assert isinstance(decision, Stop)
        assert decision.reason is StopReason.MAX_DURATION_REACHED

    def test_waiting_with_no_window_ahead_stops(self) -> None:
        decision = gate(
            schedule(windows=()),
            DEFAULT_PACE,
            paris(2026, 3, 3, 12),
            None,
            when_closed=WhenClosed.WAIT,
        )
        assert isinstance(decision, Stop)
        assert decision.reason is StopReason.WINDOW_CLOSED

    def test_deadline_reached(self) -> None:
        decision = gate(
            schedule(),
            DEFAULT_PACE,
            paris(2026, 3, 3, 23),
            deadline=paris(2026, 3, 3, 23),
            when_closed=WhenClosed.STOP,
        )
        assert isinstance(decision, Stop)
        assert decision.reason is StopReason.MAX_DURATION_REACHED


class TestOutlook:
    def test_inside_a_window_it_is_the_rest_of_that_window(self) -> None:
        moment = paris(2026, 3, 2, 23)  # Monday night
        assert schedule().outlook(moment) == WindowSpan("night", moment, paris(2026, 3, 3, 6))

    def test_outside_it_is_the_next_window(self) -> None:
        moment = paris(2026, 3, 2, 12)  # Monday noon
        assert schedule().outlook(moment) == WindowSpan(
            "night", paris(2026, 3, 2, 22), paris(2026, 3, 3, 6)
        )

    def test_exclusions_shorten_and_skip_windows(self) -> None:
        holiday = DateExclusion(date(2026, 3, 2))
        assert schedule(holiday).outlook(paris(2026, 3, 2, 12)) == WindowSpan(
            "night", paris(2026, 3, 3, 0), paris(2026, 3, 3, 6)
        )

    def test_none_when_no_window_ever_opens(self) -> None:
        assert schedule(windows=()).outlook(paris(2026, 3, 2, 12)) is None

    def test_a_span_contains_its_start_but_not_its_end(self) -> None:
        span = WindowSpan("night", paris(2026, 3, 2, 22), paris(2026, 3, 3, 6))
        assert span.contains(paris(2026, 3, 2, 22))
        assert not span.contains(paris(2026, 3, 3, 6))
