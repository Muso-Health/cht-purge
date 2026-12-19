"""In-memory implementations of every port, for tests and experiments."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import datetime, timedelta

from cht_purge.application.ports import AuditLogBusyError, PurgeResponse, UnexpectedResponseError
from cht_purge.domain.audit import BatchRecord
from cht_purge.domain.batch import PurgeRequest
from cht_purge.domain.documents import StoredDocument
from cht_purge.domain.health import (
    ApplicationHealth,
    ClusterHealth,
    IndexerTask,
    NodeHealth,
    ProbeSample,
)
from cht_purge.domain.identifiers import CandidateId, DocumentId, Revision, SequenceNumber
from cht_purge.domain.indexes import DatabaseInfo, IndexKind, IndexState, WatchedIndex
from cht_purge.domain.run import Partition


class InMemoryCandidateSource:
    def __init__(
        self, partitions: Mapping[str, Sequence[str]], fingerprint: str = "memory"
    ) -> None:
        self._partitions = {key: [CandidateId(c) for c in ids] for key, ids in partitions.items()}
        self.fingerprint_value = fingerprint
        self.truncate_to: int | None = None

    def fingerprint(self) -> str:
        return self.fingerprint_value

    def partitions(self) -> tuple[Partition, ...]:
        return tuple(Partition(key, len(ids)) for key, ids in self._partitions.items())

    def candidates(self, partition: str, offset: int, limit: int) -> tuple[CandidateId, ...]:
        if self.truncate_to is not None:
            limit = min(limit, self.truncate_to)
        return tuple(self._partitions.get(partition, [])[offset : offset + limit])


class InMemoryDocumentStore:
    def __init__(self, documents: Iterable[StoredDocument] = ()) -> None:
        self._documents = {document.id: document for document in documents}
        self._update_seq = len(self._documents)
        self._purge_seq = 0
        self.fetch_calls: list[list[DocumentId]] = []
        self.purge_calls: list[dict[DocumentId, tuple[Revision, ...]]] = []
        self.before_purge: Callable[[PurgeRequest], None] | None = None
        self.ignore_on_purge: set[DocumentId] = set()
        self.purge_error: UnexpectedResponseError | None = None
        self.fetch_error: UnexpectedResponseError | None = None
        self.info_error: UnexpectedResponseError | None = None

    @property
    def update_seq(self) -> int:
        return self._update_seq

    @property
    def purge_seq(self) -> int:
        return self._purge_seq

    def advance_purge_seq(self, count: int) -> None:
        self._purge_seq += count

    def write(self, document: StoredDocument) -> None:
        self._documents[document.id] = document
        self._update_seq += 1

    def database_info(self) -> DatabaseInfo:
        if self.info_error is not None:
            raise self.info_error
        return DatabaseInfo(
            doc_count=sum(1 for d in self._documents.values() if not d.is_deleted),
            doc_del_count=sum(1 for d in self._documents.values() if d.is_deleted),
            update_seq=SequenceNumber(self._update_seq, f"{self._update_seq}-memory"),
            purge_seq=SequenceNumber(self._purge_seq, f"{self._purge_seq}-memory"),
        )

    def fetch(self, ids: Sequence[DocumentId]) -> Mapping[DocumentId, StoredDocument | None]:
        if self.fetch_error is not None:
            raise self.fetch_error
        self.fetch_calls.append(list(ids))
        return {doc_id: self._documents.get(doc_id) for doc_id in ids}

    def purge(self, request: PurgeRequest) -> PurgeResponse:
        if self.before_purge is not None:
            self.before_purge(request)
        if self.purge_error is not None:
            raise self.purge_error
        self.purge_calls.append(dict(request))
        purged: dict[DocumentId, tuple[Revision, ...]] = {}
        for doc_id, revisions in request.items():
            document = self._documents.get(doc_id)
            if document is None or doc_id in self.ignore_on_purge:
                purged[doc_id] = ()
                continue
            removed = tuple(r for r in revisions if r in document.revisions)
            remaining = tuple(leaf for leaf in document.leaves if leaf.revision not in removed)
            if remaining:
                self._documents[doc_id] = StoredDocument(doc_id, remaining)
            else:
                del self._documents[doc_id]
            purged[doc_id] = removed
        self._purge_seq += 1
        return PurgeResponse(purged=purged, http_status=201, latency_ms=10.0)


class InMemoryIndexMonitor:
    """Indexes follow the store, catching up after ``polls_to_catch_up`` lagging observations.

    ``polls_to_catch_up = None`` means they never catch up.
    """

    def __init__(self, store: InMemoryDocumentStore, polls_to_catch_up: int | None = 0) -> None:
        self._store = store
        self.polls_to_catch_up = polls_to_catch_up
        self.pending: dict[WatchedIndex, int] = {}
        self._seen: dict[WatchedIndex, tuple[int, int]] = {}
        self._lagging_polls: dict[WatchedIndex, int] = {}
        self._initial = (store.update_seq, store.purge_seq)

    def observe(self, indexes: Sequence[WatchedIndex]) -> tuple[IndexState, ...]:
        return tuple(self._observe(index) for index in indexes)

    def _observe(self, index: WatchedIndex) -> IndexState:
        target = (self._store.update_seq, self._store.purge_seq)
        current = self._seen.setdefault(index, self._initial)
        if current != target:
            polls = self._lagging_polls.get(index, 0)
            if self.polls_to_catch_up is not None and polls >= self.polls_to_catch_up:
                current = target
                self._lagging_polls[index] = 0
            else:
                self._lagging_polls[index] = polls + 1
            self._seen[index] = current
        update_seq, purge_seq = current
        pending = self.pending.get(index, 0) + (self._store.update_seq - update_seq)
        if index.kind is IndexKind.VIEW:
            return IndexState(index, updates_pending=pending, update_seq=None, purge_seq=purge_seq)
        return IndexState(
            index,
            updates_pending=None,
            update_seq=self._store.update_seq - pending,
            purge_seq=purge_seq,
        )

    def max_purge_seq_behind(self) -> int:
        return max(
            (self._store.purge_seq - purge_seq for _, purge_seq in self._seen.values()), default=0
        )


class InMemoryClusterHealth:
    def __init__(
        self,
        cluster_nodes: tuple[str, ...],
        all_nodes: tuple[str, ...],
        unreachable: tuple[str, ...] = (),
        indexer_tasks: tuple[IndexerTask, ...] = (),
    ) -> None:
        self.cluster_nodes = cluster_nodes
        self.all_nodes = all_nodes
        self.unreachable = unreachable
        self.indexer_tasks = indexer_tasks
        self.error: UnexpectedResponseError | None = None

    @classmethod
    def healthy(cls, nodes: tuple[str, ...]) -> InMemoryClusterHealth:
        return cls(cluster_nodes=nodes, all_nodes=nodes)

    def cluster_health(self) -> ClusterHealth:
        if self.error is not None:
            raise self.error
        return ClusterHealth(
            cluster_nodes=self.cluster_nodes,
            all_nodes=self.all_nodes,
            nodes=tuple(
                NodeHealth(name, name not in self.unreachable, 1, 100, 1_000_000)
                for name in self.all_nodes
            ),
            indexer_tasks=self.indexer_tasks,
        )


class InMemoryApplicationHealth:
    def __init__(
        self,
        samples: tuple[ProbeSample, ...],
        sentinel_backlog: int | None = 0,
        version: str | None = "test",
    ) -> None:
        self.samples = samples
        self.sentinel_backlog = sentinel_backlog
        self.version = version
        self.error: UnexpectedResponseError | None = None

    @classmethod
    def healthy(cls) -> InMemoryApplicationHealth:
        return cls((ProbeSample("/api/info", 50.0, ok=True, detail="200"),))

    def application_health(self) -> ApplicationHealth:
        if self.error is not None:
            raise self.error
        return ApplicationHealth(self.samples, self.sentinel_backlog, self.version)


class InMemoryAuditLog:
    def __init__(self, records: Iterable[BatchRecord] = ()) -> None:
        self._records = list(records)
        self.locked = False

    def records(self) -> tuple[BatchRecord, ...]:
        return tuple(self._records)

    def append(self, record: BatchRecord) -> None:
        self._records.append(record)

    @contextmanager
    def exclusive(self) -> Iterator[None]:
        if self.locked:
            raise AuditLogBusyError("audit log already held")
        self.locked = True
        try:
            yield
        finally:
            self.locked = False


class FakeClock:
    def __init__(self, start: datetime) -> None:
        self._now = start
        self._monotonic = 0.0
        self.sleeps: list[float] = []

    def now(self) -> datetime:
        return self._now

    def monotonic(self) -> float:
        return self._monotonic

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self._monotonic += seconds
        self._now += timedelta(seconds=seconds)
