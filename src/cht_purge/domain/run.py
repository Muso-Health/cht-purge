"""The purge run aggregate: where the next batch starts, and when the run stops."""

from __future__ import annotations

import dataclasses
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from .audit import BatchRecord
from .batch import BatchSize
from .run_mode import RunMode
from .stop import Stop, StopReason

__all__ = [
    "BatchPosition",
    "CandidateSourceChangedError",
    "Checkpoint",
    "Partition",
    "PurgeRun",
    "RunMode",
]


class CandidateSourceChangedError(Exception):
    """The candidate list differs from the one the recorded progress refers to."""


@dataclass(frozen=True)
class Partition:
    key: str
    size: int

    def __post_init__(self) -> None:
        if self.size < 0:
            raise ValueError(f"partition {self.key!r} cannot have a negative size")


@dataclass(frozen=True)
class Checkpoint:
    """Progress recorded by executed batches. Dry runs never move it."""

    offsets: Mapping[str, int]
    purged_counts: Mapping[str, int]
    last_batch_number: int
    source_fingerprint: str | None

    @classmethod
    def empty(cls) -> Checkpoint:
        return cls({}, {}, 0, None)

    @classmethod
    def from_records(cls, records: Iterable[BatchRecord]) -> Checkpoint:
        offsets: dict[str, int] = {}
        purged: dict[str, int] = {}
        last_number = 0
        fingerprint: str | None = None
        for record in records:
            if record.mode is not RunMode.EXECUTE:
                continue
            offsets[record.partition] = offsets.get(record.partition, 0) + record.consumed
            purged[record.partition] = purged.get(record.partition, 0) + len(record.purged)
            last_number = max(last_number, record.batch_number)
            fingerprint = record.source_fingerprint
        return cls(offsets, purged, last_number, fingerprint)

    def offset(self, partition: str) -> int:
        return self.offsets.get(partition, 0)

    def purged(self, partition: str) -> int:
        return self.purged_counts.get(partition, 0)


@dataclass(frozen=True)
class BatchPosition:
    partition: str
    offset: int
    limit: int
    batch_number: int


class PurgeRun:
    def __init__(
        self,
        *,
        run_id: str,
        mode: RunMode,
        max_batches: int,
        batch_size: BatchSize,
        partitions: tuple[Partition, ...],
        offsets: dict[str, int],
        next_batch_number: int,
        source_fingerprint: str,
    ) -> None:
        if max_batches < 1:
            raise ValueError("max_batches must be at least 1")
        self.run_id = run_id
        self.mode = mode
        self.max_batches = max_batches
        self.batch_size = batch_size
        self.partitions = partitions
        self.source_fingerprint = source_fingerprint
        self._offsets = offsets
        self._next_batch_number = next_batch_number
        self.batches_done = 0
        self._stop: Stop | None = None

    @classmethod
    def start(
        cls,
        *,
        run_id: str,
        mode: RunMode,
        max_batches: int,
        batch_size: BatchSize,
        partitions: tuple[Partition, ...],
        checkpoint: Checkpoint,
        source_fingerprint: str,
    ) -> PurgeRun:
        recorded = checkpoint.source_fingerprint
        if recorded is not None and recorded != source_fingerprint:
            raise CandidateSourceChangedError(
                f"candidate source fingerprint is {source_fingerprint}, "
                f"but recorded progress refers to {recorded}"
            )
        return cls(
            run_id=run_id,
            mode=mode,
            max_batches=max_batches,
            batch_size=batch_size,
            partitions=partitions,
            offsets={p.key: checkpoint.offset(p.key) for p in partitions},
            next_batch_number=checkpoint.last_batch_number + 1,
            source_fingerprint=source_fingerprint,
        )

    @property
    def stop(self) -> Stop | None:
        if self._stop is None and self._position() is None:
            self._stop = Stop(StopReason.CANDIDATES_EXHAUSTED, "every partition is done")
        return self._stop

    def halt(self, stop: Stop) -> None:
        if self._stop is None:
            self._stop = stop

    def next_position(self) -> BatchPosition | None:
        if self.stop is not None:
            return None
        return self._position()

    def _position(self) -> BatchPosition | None:
        for partition in self.partitions:
            offset = self._offsets.get(partition.key, 0)
            if offset < partition.size:
                return BatchPosition(
                    partition=partition.key,
                    offset=offset,
                    limit=min(self.batch_size.value, partition.size - offset),
                    batch_number=self._next_batch_number,
                )
        return None

    def record(self, record: BatchRecord) -> BatchRecord:
        """Advance with a finished batch; return it with the stop reason the run reached, if any."""
        position = self.next_position()
        if position is None or (record.partition, record.offset, record.batch_number) != (
            position.partition,
            position.offset,
            position.batch_number,
        ):
            raise ValueError(f"batch record does not match the expected position {position}")
        self._offsets[record.partition] = record.offset + record.consumed
        self._next_batch_number += 1
        self.batches_done += 1
        if record.stop is not None:
            self.halt(record.stop)
        elif self.batches_done >= self.max_batches:
            self.halt(Stop(StopReason.MAX_BATCHES_REACHED, f"{self.batches_done} batch(es) done"))
        if self.stop is not None and record.stop is None:
            return dataclasses.replace(record, stop=self.stop)
        return record
