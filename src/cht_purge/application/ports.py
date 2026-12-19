"""Ports: what the use cases need from the outside world."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from cht_purge.domain.audit import BatchRecord, RunRecord
from cht_purge.domain.batch import PurgeRequest
from cht_purge.domain.candidates import CandidateCursor, CandidateSlice
from cht_purge.domain.documents import StoredDocument
from cht_purge.domain.health import ApplicationHealth, ClusterHealth
from cht_purge.domain.identifiers import DocumentId, Revision
from cht_purge.domain.indexes import DatabaseInfo, IndexState, WatchedIndex
from cht_purge.domain.outcomes import Outcome
from cht_purge.domain.progress import Alert, PartitionProgress
from cht_purge.domain.targets import Target


class UnexpectedResponseError(Exception):
    """Raised by an adapter for any response outside the contract it implements."""


class AuditLogBusyError(Exception):
    """Another run holds the target."""


class AuditLogUnavailableError(Exception):
    """Runs and batches can no longer be recorded, or the hold on the target was lost."""


@dataclass(frozen=True)
class PurgeResponse:
    purged: Mapping[DocumentId, tuple[Revision, ...]]
    http_status: int
    latency_ms: float


class CandidateSource(Protocol):
    """Hands out pending candidates of a target, one partition at a time, in partition order,
    and keeps their outcomes."""

    def fingerprint(self) -> str: ...

    def next_pending(
        self, target: Target, after: CandidateCursor | None, limit: int
    ) -> CandidateSlice | None:
        """Up to ``limit`` pending candidates after ``after``, never across two partitions.

        For a target with a prerequisite, only candidates whose prerequisite is satisfied.
        ``None`` when nothing is left.
        """
        ...

    def progress(self, target: Target) -> tuple[PartitionProgress, ...]: ...

    def record_outcomes(self, target: Target, outcomes: Sequence[Outcome]) -> None:
        """Settle pending candidates. An outcome for a candidate that is no longer pending is
        ignored, so recording twice never counts twice."""
        ...


class DocumentStore(Protocol):
    """One database of the target instance."""

    def database_info(self) -> DatabaseInfo: ...

    def fetch(
        self, ids: Sequence[DocumentId], concurrency: int = 1
    ) -> Mapping[DocumentId, StoredDocument | None]:
        """Every leaf revision of each id; ``None`` for an id that does not exist."""
        ...

    def purge(self, request: PurgeRequest) -> PurgeResponse: ...


class IndexMonitor(Protocol):
    def observe(self, indexes: Sequence[WatchedIndex]) -> tuple[IndexState, ...]: ...


class ClusterHealthProbe(Protocol):
    def cluster_health(self) -> ClusterHealth: ...


class ApplicationHealthProbe(Protocol):
    def application_health(self) -> ApplicationHealth: ...


class AuditLog(Protocol):
    """Runs and batches of one target."""

    def start_run(self, run: RunRecord) -> None: ...

    def finish_run(self, run: RunRecord) -> None: ...

    def append(self, record: BatchRecord) -> None: ...

    def last_batch_number(self) -> int: ...

    def recorded_fingerprint(self) -> str | None: ...

    def latest_run_batches(self, limit: int) -> tuple[BatchRecord, ...]:
        """The last ``limit`` executed batches of the most recent run that executed any."""
        ...

    def recent_alerts(self, limit: int) -> tuple[Alert, ...]: ...

    def last_run(self) -> RunRecord | None: ...

    def abandon_unfinished(self, at: datetime) -> tuple[str, ...]:
        """Close every run that never recorded its end, with stop reason ``abandoned``.

        Called while holding the target, so no such run can still be alive.
        """
        ...

    def exclusive(self) -> AbstractContextManager[None]:
        """Hold the target for one run; raise :class:`AuditLogBusyError` if already held."""
        ...


class Clock(Protocol):
    def now(self) -> datetime: ...

    def monotonic(self) -> float: ...

    def sleep(self, seconds: float) -> None: ...
