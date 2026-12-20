"""Retrying read-only requests after a transient failure: how often, and how long to wait."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass


@dataclass(frozen=True)
class RetryPolicy:
    """At most ``max_attempts`` attempts in all, waiting ``first_delay_seconds`` before the
    first retry and twice as long before each next one, never more than ``max_wait_seconds``
    in all."""

    max_attempts: int = 4
    max_wait_seconds: float = 10.0
    first_delay_seconds: float = 0.5

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if self.max_wait_seconds < 0:
            raise ValueError("max_wait_seconds must not be negative")
        if self.first_delay_seconds < 0:
            raise ValueError("first_delay_seconds must not be negative")

    def delay_before(self, attempt: int, waited: float) -> float | None:
        """The wait before attempt number ``attempt`` (2 is the first retry), or ``None`` when
        no further attempt is allowed."""
        remaining = self.max_wait_seconds - waited
        if attempt > self.max_attempts or remaining <= 0:
            return None
        return min(self.first_delay_seconds * 2 ** (attempt - 2), remaining)


NO_RETRY = RetryPolicy(max_attempts=1, max_wait_seconds=0)


@dataclass(frozen=True)
class Retry:
    """``attempt`` failed for ``reason``; the next one follows after ``wait_seconds``."""

    operation: str
    attempt: int
    reason: str
    wait_seconds: float


@dataclass(frozen=True)
class RetryTally:
    count: int = 0
    wait_seconds: float = 0.0

    @classmethod
    def of(cls, retries: Iterable[Retry]) -> RetryTally:
        done = tuple(retries)
        return cls(len(done), sum(r.wait_seconds for r in done))

    def __add__(self, other: RetryTally) -> RetryTally:
        return RetryTally(self.count + other.count, self.wait_seconds + other.wait_seconds)
