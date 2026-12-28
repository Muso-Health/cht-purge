"""The purge run aggregate: batch numbering, the in-run cursor, and when the run stops."""

from __future__ import annotations

import dataclasses
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum

from .audit import BatchRecord
from .batch import PurgeStatus
from .candidates import CandidateCursor, CandidateSlice
from .indexes import ForcedUpdateHistory
from .pace import Pace
from .run_mode import RunMode
from .stop import Stop, StopReason
from .timing import CatchUpWaits, Phase

__all__ = [
    "BatchResult",
    "CandidateSourceChangedError",
    "Checkpoint",
    "PurgeRun",
    "RunMode",
]


class BatchResult(StrEnum):
    """What one batch came to; every batch has exactly one result."""

    PURGED = "purged"
    NOTHING_TO_PURGE = "nothing_to_purge"
    DRY_RUN = "dry_run"
    STOPPED_BEFORE_PURGE = "stopped_before_purge"
    PURGE_FAILED = "purge_failed"

    @classmethod
    def of(cls, record: BatchRecord) -> BatchResult:
        if record.purged:
            return cls.PURGED
        match record.purge.status:
            case PurgeStatus.NOTHING_TO_PURGE:
                return cls.NOTHING_TO_PURGE
            case PurgeStatus.SKIPPED_DRY_RUN:
                return cls.DRY_RUN
            case PurgeStatus.NOT_ATTEMPTED:
                return cls.STOPPED_BEFORE_PURGE
            case _:
                return cls.PURGE_FAILED


class CandidateSourceChangedError(Exception):
    """The candidate list differs from the one the recorded progress refers to."""


@dataclass(frozen=True)
class Checkpoint:
    """Progress of a source without state of its own, as consumed offsets per partition.

    Only executed batches move it; dry runs never do.
    """

    offsets: Mapping[str, int]
    last_batch_number: int
    source_fingerprint: str | None

    @classmethod
    def from_records(cls, records: Iterable[BatchRecord]) -> Checkpoint:
        offsets: dict[str, int] = {}
        last_number = 0
        fingerprint: str | None = None
        for record in records:
            if record.mode is not RunMode.EXECUTE:
                continue
            offsets[record.partition] = offsets.get(record.partition, 0) + record.consumed
            last_number = max(last_number, record.batch_number)
            fingerprint = record.source_fingerprint
        return cls(offsets, last_number, fingerprint)

    def offset(self, partition: str) -> int:
        return self.offsets.get(partition, 0)


class PurgeRun:
    """One run against one target. The candidate source decides what comes next; the run decides
    whether there is a next batch at all."""

    def __init__(
        self,
        *,
        run_id: str,
        target: str,
        mode: RunMode,
        max_batches: int | None,
        next_batch_number: int,
        source_fingerprint: str,
    ) -> None:
        if max_batches is not None and max_batches < 1:
            raise ValueError("max_batches must be at least 1")
        self.run_id = run_id
        self.target = target
        self.mode = mode
        self.max_batches = max_batches
        self.source_fingerprint = source_fingerprint
        self.batches_done = 0
        self.last_record: BatchRecord | None = None
        self.purged = 0
        self.retries = 0
        self.paces: tuple[Pace, ...] = ()
        self._results: Counter[BatchResult] = Counter()
        self._catch_up_seconds: list[float] = []
        self.forced_updates = ForcedUpdateHistory()
        self.forced_batches = 0
        self._attempts_before = 0
        self._next_batch_number = next_batch_number
        self._cursor: CandidateCursor | None = None
        self._open: tuple[int, CandidateSlice] | None = None
        self._stop: Stop | None = None

    @classmethod
    def start(
        cls,
        *,
        run_id: str,
        target: str,
        mode: RunMode,
        max_batches: int | None,
        last_batch_number: int,
        recorded_fingerprint: str | None,
        source_fingerprint: str,
    ) -> PurgeRun:
        if recorded_fingerprint is not None and recorded_fingerprint != source_fingerprint:
            raise CandidateSourceChangedError(
                f"candidate source fingerprint is {source_fingerprint}, "
                f"but recorded progress refers to {recorded_fingerprint}"
            )
        return cls(
            run_id=run_id,
            target=target,
            mode=mode,
            max_batches=max_batches,
            next_batch_number=last_batch_number + 1,
            source_fingerprint=source_fingerprint,
        )

    @property
    def stop(self) -> Stop | None:
        return self._stop

    @property
    def next_batch_number(self) -> int:
        return self._next_batch_number

    @property
    def cursor(self) -> CandidateCursor | None:
        return self._cursor

    def count_retries(self, count: int) -> None:
        """Retries made outside any batch, such as during a health check before one."""
        self.retries += count

    def halt(self, stop: Stop) -> None:
        if self._stop is None:
            self._stop = stop

    def begin(self, candidates: CandidateSlice) -> int:
        """Open the next batch on these candidates and return its number."""
        if self._stop is not None:
            raise ValueError(f"the run has stopped: {self._stop.reason}")
        if self._open is not None:
            raise ValueError("a batch is already open")
        self._open = (self._next_batch_number, candidates)
        return self._next_batch_number

    @property
    def batch_results(self) -> tuple[tuple[BatchResult, int], ...]:
        """How many batches came to each result, in a fixed order, results never reached left
        out."""
        return tuple(
            (result, self._results[result]) for result in BatchResult if self._results[result]
        )

    @property
    def catch_up_waits(self) -> CatchUpWaits | None:
        """Over the batches that waited for the indexes at all, however shortly."""
        return CatchUpWaits.of(self._catch_up_seconds)

    def record(self, record: BatchRecord) -> BatchRecord:
        """Close the open batch; return its record with the stop reason the run reached, if any."""
        if self._open is None:
            raise ValueError("no batch is open")
        number, candidates = self._open
        if record.batch_number != number or record.partition != candidates.partition:
            raise ValueError(f"batch record does not match the open batch {number}")
        self._open = None
        self._cursor = candidates.cursor
        self._next_batch_number += 1
        self.batches_done += 1
        self.last_record = record
        self.purged += len(record.purged)
        self._results[BatchResult.of(record)] += 1
        self.retries += len(record.retries)
        self.forced_batches += self.forced_updates.attempts > self._attempts_before
        self._attempts_before = self.forced_updates.attempts
        if Phase.CATCH_UP in record.phases.seconds:
            self._catch_up_seconds.append(record.phases[Phase.CATCH_UP])
        if record.pace is not None and record.pace not in self.paces:
            self.paces = (*self.paces, record.pace)
        if record.stop is not None:
            self.halt(record.stop)
        elif self.max_batches is not None and self.batches_done >= self.max_batches:
            self.halt(Stop(StopReason.MAX_BATCHES_REACHED, f"{self.batches_done} batch(es) done"))
        if self._stop is not None and record.stop is None:
            return dataclasses.replace(record, stop=self._stop)
        return record
