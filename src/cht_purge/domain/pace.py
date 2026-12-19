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
