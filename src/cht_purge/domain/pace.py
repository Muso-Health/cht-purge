from __future__ import annotations

from dataclasses import dataclass

from .batch import BatchSize

MAX_FETCH_CONCURRENCY = 32


@dataclass(frozen=True)
class Pace:
    """How hard a run works: documents per batch, pause between batches, parallel fetches."""

    batch_size: BatchSize
    pause_seconds: float
    fetch_concurrency: int = 1

    def __post_init__(self) -> None:
        if self.pause_seconds < 0:
            raise ValueError("pause_seconds must not be negative")
        if not 1 <= self.fetch_concurrency <= MAX_FETCH_CONCURRENCY:
            raise ValueError(f"fetch_concurrency must be between 1 and {MAX_FETCH_CONCURRENCY}")


@dataclass(frozen=True)
class PaceOverride:
    """Pace values given for one execution; each replaces that value in every pace."""

    batch_size: int | None = None
    pause_seconds: float | None = None
    fetch_concurrency: int | None = None

    def __post_init__(self) -> None:
        self.apply(Pace(BatchSize(1), 0.0))

    @property
    def given(self) -> tuple[str, ...]:
        return tuple(
            name
            for name in ("batch_size", "pause_seconds", "fetch_concurrency")
            if getattr(self, name) is not None
        )

    @property
    def empty(self) -> bool:
        return not self.given

    def apply(self, pace: Pace) -> Pace:
        return Pace(
            BatchSize(self.batch_size) if self.batch_size is not None else pace.batch_size,
            self.pause_seconds if self.pause_seconds is not None else pace.pause_seconds,
            self.fetch_concurrency
            if self.fetch_concurrency is not None
            else pace.fetch_concurrency,
        )
