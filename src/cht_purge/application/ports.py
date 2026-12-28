"""Ports: what the use cases need from the outside world."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from cht_purge.domain.audit import BatchRecord, RunRecord
from cht_purge.domain.batch import PurgeLimits, PurgeRequest
from cht_purge.domain.candidate_files import CandidateFile, FileImport, ImportSummary
from cht_purge.domain.candidates import Candidate, CandidateCursor, CandidateSlice
from cht_purge.domain.documents import StoredDocument
from cht_purge.domain.health import ActiveTask, ApplicationHealth, ClusterHealth
from cht_purge.domain.identifiers import CandidateId, DocumentId, Revision
from cht_purge.domain.indexes import DatabaseInfo, ForcedUpdate, IndexState, WatchedIndex
from cht_purge.domain.outcomes import Outcome
from cht_purge.domain.progress import Alert, PartitionProgress
from cht_purge.domain.retry import Retry
from cht_purge.domain.targets import Target
from cht_purge.domain.verification import (
    CheckSlice,
    Finding,
    Presence,
    Repair,
    Sampling,
    VerificationBatch,
    VerificationPass,
    VerificationRun,
    VerificationScope,
)


class UnexpectedResponseError(Exception):
    """Raised by an adapter for any response outside the contract it implements."""


class UnavailableError(UnexpectedResponseError):
    """A transient failure (no connection, a timeout, a server error) that outlasted every retry:
    the same request may well succeed later."""


class AuditLogBusyError(Exception):
    """Another run holds the target."""


class AuditLogUnavailableError(Exception):
    """Runs and batches can no longer be recorded, or the hold on the target was lost."""


@dataclass(frozen=True)
class PurgeResponse:
    purged: Mapping[DocumentId, tuple[Revision, ...]]
    http_status: int
    latency_ms: float


class CandidateFilesError(Exception):
    """Candidate files cannot be listed or read, or not imported as asked."""


class CandidateImportRefusedError(Exception):
    """A candidate file contradicts itself or the list; nothing of it was loaded."""


class CandidateImportBusyError(Exception):
    """Another import into the same list is running."""


class CandidateFiles(Protocol):
    """Where candidate files are kept: one file, or every file under a folder or prefix."""

    def files(self, location: str) -> Sequence[CandidateFile]:
        """The file at ``location``, or every file under it, recursively, in name order."""
        ...

    def lines(self, file: CandidateFile) -> AbstractContextManager[Iterable[bytes]]:
        """The file's lines, decompressed, read as they are consumed."""
        ...


class CandidateReading(Protocol):
    """The candidates of one file; ``sha256`` is that of its content once read to the end."""

    def __iter__(self) -> Iterator[Candidate]: ...

    @property
    def sha256(self) -> str: ...


class CandidateLoader(Protocol):
    """Adds the candidates of files to a list, one file per transaction, and records each
    import run: when, from where, which files, with which result."""

    def begin(self, list_name: str, source: str, expected_rows: int | None) -> int:
        """Records a new import run and holds the list until ``end``; raises
        CandidateImportBusyError if another import holds it."""
        ...

    def earlier(self, list_name: str, file: CandidateFile) -> FileImport | None:
        """The import that already loaded this file, same location, size and checksum."""
        ...

    def load(
        self,
        import_run: int,
        list_name: str,
        file: CandidateFile,
        read: Callable[[], AbstractContextManager[CandidateReading]],
    ) -> FileImport:
        """``read`` opens the file again from its start each time it is called, so a load
        interrupted by a dropped connection is done again from the start."""
        ...

    def end(self, import_run: int, summary: ImportSummary) -> None: ...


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

    def purge_limits(self) -> PurgeLimits:
        """What the server accepts in one purge request, as far as it can be read."""
        ...


@dataclass(frozen=True)
class PresenceCheck:
    """Which documents exist; ``method`` says how they were checked (for example ``bulk``)."""

    presence: Mapping[DocumentId, Presence | None]
    method: str


class DocumentPresence(Protocol):
    """Existence of documents, many per request where the database allows it."""

    def presence(self, ids: Sequence[DocumentId], concurrency: int = 1) -> PresenceCheck:
        """Every id is reported: ``None`` for a document that does not exist."""
        ...


class VerificationSource(Protocol):
    """Hands out purged candidates of a target for verification passes."""

    def purged_population(self, target: Target, partitions: tuple[str, ...]) -> int:
        """Purged candidates of the target in these partitions (all when empty)."""
        ...

    def purged_candidates(
        self, target: Target, ids: Sequence[CandidateId]
    ) -> tuple[Candidate, ...]:
        """Those of ``ids`` recorded as purged for the target, in the given order."""
        ...

    def next_purged(
        self,
        target: Target,
        scope: VerificationScope,
        sampling: Sampling | None,
        after: CandidateCursor | None,
        limit: int,
    ) -> CheckSlice | None:
        """Up to ``limit`` purged candidates of the scope after ``after``, in (partition,
        candidate id) order, never across two partitions; ``None`` when nothing is left."""
        ...


class VerificationLog(Protocol):
    """Verification passes, their runs and their findings, for one target."""

    def latest_pass(self, scope_key: str) -> VerificationPass | None: ...

    def last_pass(self) -> VerificationPass | None: ...

    def start_pass(self, verification: VerificationPass) -> None: ...

    def record_batch(self, verification: VerificationPass, batch: VerificationBatch) -> None:
        """Store the reappeared findings of ``batch`` and ``verification`` as advanced by it,
        once: a batch whose ``after`` is no longer the stored cursor is ignored."""
        ...

    def record_repairs(self, verification: VerificationPass, repairs: Sequence[Repair]) -> None:
        """Close reappeared findings; a finding already closed is left as it is."""
        ...

    def open_findings(
        self, pass_id: str, after: CandidateCursor | None, limit: int
    ) -> tuple[Finding, ...]:
        """Reappeared findings of the pass neither purged again nor left alone, in (partition,
        candidate id) order after ``after``."""
        ...

    def finish_pass(self, verification: VerificationPass) -> None: ...

    def start_run(self, run: VerificationRun) -> None: ...

    def finish_run(self, run: VerificationRun) -> None: ...

    def abandon_unfinished(self, at: datetime) -> tuple[str, ...]:
        """Close every verification run that never recorded its end."""
        ...


class IndexMonitor(Protocol):
    def observe(self, indexes: Sequence[WatchedIndex]) -> tuple[IndexState, ...]:
        """The state of each index, in order. Read-only: it updates no index."""
        ...


class IndexUpdater(Protocol):
    """Makes the server bring indexes up to date now. Kept apart from :class:`IndexMonitor`,
    which only ever reads."""

    def update(
        self, indexes: Sequence[WatchedIndex], timeout_seconds: float
    ) -> tuple[ForcedUpdate, ...]:
        """One result per index, in order, all asked for at once and each within the timeout.
        Never raises for a request that failed, and never repeats one."""
        ...


class ClusterHealthProbe(Protocol):
    def cluster_health(self) -> ClusterHealth: ...

    def active_tasks(self) -> tuple[ActiveTask, ...]:
        """The tasks running on the cluster, of every type, without the rest of its health."""
        ...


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


class RetryCounter(Protocol):
    """Retries of read-only requests made by adapters, each reported once."""

    def drain(self) -> tuple[Retry, ...]:
        """The retries made since the last call."""
        ...


class Clock(Protocol):
    def now(self) -> datetime: ...

    def monotonic(self) -> float: ...

    def sleep(self, seconds: float) -> None: ...
