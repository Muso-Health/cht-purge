"""Ports: what the use cases need from the outside world."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from cht_purge.domain.audit import BatchRecord
from cht_purge.domain.batch import PurgeRequest
from cht_purge.domain.documents import StoredDocument
from cht_purge.domain.health import ApplicationHealth, ClusterHealth
from cht_purge.domain.identifiers import CandidateId, DocumentId, Revision
from cht_purge.domain.indexes import DatabaseInfo, IndexState, WatchedIndex
from cht_purge.domain.run import Partition


class UnexpectedResponseError(Exception):
    """Raised by an adapter for any response outside the contract it implements."""


class AuditLogBusyError(Exception):
    """Another process holds the audit log."""


@dataclass(frozen=True)
class PurgeResponse:
    purged: Mapping[DocumentId, tuple[Revision, ...]]
    http_status: int
    latency_ms: float


class CandidateSource(Protocol):
    """Candidate ids grouped in ordered partitions. Must not change while a purge is in progress."""

    def fingerprint(self) -> str: ...

    def partitions(self) -> tuple[Partition, ...]: ...

    def candidates(self, partition: str, offset: int, limit: int) -> tuple[CandidateId, ...]: ...


class DocumentStore(Protocol):
    """One database of the target instance."""

    def database_info(self) -> DatabaseInfo: ...

    def fetch(self, ids: Sequence[DocumentId]) -> Mapping[DocumentId, StoredDocument | None]:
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
    def records(self) -> tuple[BatchRecord, ...]: ...

    def append(self, record: BatchRecord) -> None: ...

    def exclusive(self) -> AbstractContextManager[None]:
        """Hold the log for one run; raise :class:`AuditLogBusyError` if already held."""
        ...


class Clock(Protocol):
    def now(self) -> datetime: ...

    def monotonic(self) -> float: ...

    def sleep(self, seconds: float) -> None: ...
