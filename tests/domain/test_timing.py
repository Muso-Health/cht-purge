import pytest

from cht_purge.domain.timing import CatchUpWaits, Phase, PhaseTimes, RunTiming


class TestPhaseTimes:
    def test_other_takes_what_no_phase_accounts_for(self) -> None:
        times = PhaseTimes({Phase.FETCH: 4.0, Phase.PURGE: 1.5}).completed(8.0)
        assert times[Phase.OTHER] == 2.5
        assert times.total == 8.0

    def test_other_is_never_negative(self) -> None:
        assert PhaseTimes({Phase.FETCH: 4.0}).completed(3.0)[Phase.OTHER] == 0.0

    def test_sums_phase_by_phase(self) -> None:
        total = PhaseTimes({Phase.FETCH: 1.0}) + PhaseTimes({Phase.FETCH: 2.0, Phase.PAUSE: 10.0})
        assert (total[Phase.FETCH], total[Phase.PAUSE], total[Phase.CATCH_UP]) == (3.0, 10.0, 0.0)

    def test_equal_whatever_the_zero_phases(self) -> None:
        assert PhaseTimes({Phase.FETCH: 1.0, Phase.PURGE: 0.0}) == PhaseTimes({Phase.FETCH: 1.0})

    def test_cannot_be_negative(self) -> None:
        with pytest.raises(ValueError, match="negative"):
            PhaseTimes({Phase.PAUSE: -1.0})

    def test_every_phase_has_a_label(self) -> None:
        assert Phase.STATE.label == "state recording"
        assert all(phase.label for phase in Phase)


class TestRunTiming:
    def test_the_breakdown_adds_up_to_the_wall_clock_duration(self) -> None:
        timing = RunTiming.of(3600.0, PhaseTimes({Phase.CATCH_UP: 1600.0, Phase.PAUSE: 860.0}))
        assert timing.phases.total == 3600.0
        assert timing.phases[Phase.OTHER] == 1140.0

    def test_rates_per_hour(self) -> None:
        timing = RunTiming.of(1800.0, PhaseTimes())
        assert timing.per_hour(4000) == 8000.0

    def test_no_rate_for_an_instant_run(self) -> None:
        assert RunTiming.of(0.0, PhaseTimes()).per_hour(5) is None


class TestCatchUpWaits:
    def test_nothing_measured(self) -> None:
        assert CatchUpWaits.of([]) is None

    def test_median_maximum_and_long_waits(self) -> None:
        assert CatchUpWaits.of([1.0, 62.0, 30.0, 3.0]) == CatchUpWaits(16.5, 62.0, 1)
        assert CatchUpWaits.of([63.0, 1.0, 40.0]) == CatchUpWaits(40.0, 63.0, 2)
