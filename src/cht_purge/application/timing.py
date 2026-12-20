from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

from cht_purge.domain.timing import Phase, PhaseTimes

from .ports import Clock


class PhaseTimer:
    """Adds up the monotonic time spent in each phase."""

    def __init__(self, clock: Clock) -> None:
        self._clock = clock
        self._started = clock.monotonic()
        self._times = PhaseTimes()

    @contextmanager
    def measure(self, phase: Phase) -> Iterator[None]:
        started = self._clock.monotonic()
        try:
            yield
        finally:
            self.add(phase, self._clock.monotonic() - started)

    def add(self, phase: Phase, seconds: float) -> None:
        self._times = self._times.plus([(phase, max(0.0, seconds))])

    def include(self, times: PhaseTimes) -> None:
        self._times += times

    @property
    def elapsed(self) -> float:
        return self._clock.monotonic() - self._started

    @property
    def times(self) -> PhaseTimes:
        return self._times
