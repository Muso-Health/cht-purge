"""In-memory implementations of every port, for tests and experiments."""

from __future__ import annotations

import dataclasses
import hashlib
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from datetime import datetime, timedelta

from cht_purge.application.ports import (
    AuditLogBusyError,
    AuditLogUnavailableError,
    CandidateFilesError,
    CandidateImportBusyError,
    CandidateImportRefusedError,
    CandidateReading,
    PresenceCheck,
    PurgeResponse,
    UnexpectedResponseError,
)
from cht_purge.domain.audit import BatchRecord, RunRecord
from cht_purge.domain.batch import COUCHDB_PURGE_DEFAULTS, PurgeLimits, PurgeRequest
from cht_purge.domain.candidate_files import (
    CandidateFile,
    FileImport,
    ImportSummary,
    PartitionCount,
)
from cht_purge.domain.candidates import Candidate, CandidateCursor, CandidateSlice
from cht_purge.domain.documents import StoredDocument
from cht_purge.domain.health import (
    ActiveTask,
    ApplicationHealth,
    ClusterHealth,
    NodeHealth,
    ProbeSample,
)
from cht_purge.domain.identifiers import CandidateId, DocumentId, Revision, SequenceNumber
from cht_purge.domain.indexes import (
    DatabaseInfo,
    ForcedUpdate,
    ForcedUpdateResult,
    IndexKind,
    IndexState,
    WatchedIndex,
)
from cht_purge.domain.outcomes import SATISFIES_PREREQUISITE, Outcome, OutcomeStatus
from cht_purge.domain.progress import (
    Alert,
    PartitionProgress,
    alerts_of,
    last_batch_number,
    latest_run_batches,
    recorded_fingerprint,
)
from cht_purge.domain.stop import abandoned
from cht_purge.domain.targets import Target
from cht_purge.domain.verification import (
    CheckSlice,
    Finding,
    FindingStatus,
    Presence,
    Repair,
    Sampling,
    VerificationBatch,
    VerificationPass,
    VerificationRun,
    VerificationScope,
)


def sample_key(seed: int, candidate_id: str) -> float:
    """A stable number in [0, 1) per candidate and seed, for sampling."""
    digest = hashlib.sha256(f"{seed}:{candidate_id}".encode()).digest()
    return int.from_bytes(digest[:8], "big") / 2**64


class InMemoryCandidateFiles:
    """Files by location; a location ending without a file name lists what lies under it."""

    def __init__(self, contents: Mapping[str, bytes]) -> None:
        self.contents = dict(contents)
        self.opened: list[str] = []

    def sha256(self, location: str) -> str:
        return hashlib.sha256(self.contents[location]).hexdigest()

    def files(self, location: str) -> Sequence[CandidateFile]:
        if location in self.contents:
            names = [location]
        else:
            folder = location.rstrip("/") + "/"
            names = sorted(name for name in self.contents if name.startswith(folder))
        return [
            CandidateFile(name, len(self.contents[name]), f"sha256:{self.sha256(name)}")
            for name in names
        ]

    @contextmanager
    def lines(self, file: CandidateFile) -> Iterator[Iterable[bytes]]:
        if file.location not in self.contents:
            raise CandidateFilesError(f"cannot read {file.location}")
        self.opened.append(file.location)
        yield iter(self.contents[file.location].splitlines(keepends=True))


class InMemoryCandidateLoader:
    """Candidate lists with the loading rules of the real system of record."""

    def __init__(self) -> None:
        self.candidates: dict[str, dict[str, Candidate]] = {}
        self.imports: list[tuple[str, FileImport]] = []
        self.runs: list[ImportSummary] = []
        self.busy: set[str] = set()
        self._holding: dict[int, str] = {}
        self.fail_first_attempts = 0

    def begin(self, list_name: str, source: str, expected_rows: int | None) -> int:
        if list_name in self.busy:
            raise CandidateImportBusyError(f"another import into list {list_name} is running")
        self.busy.add(list_name)
        import_run = len(self._holding) + 1
        self._holding[import_run] = list_name
        return import_run

    def earlier(self, list_name: str, file: CandidateFile) -> FileImport | None:
        for name, imported in reversed(self.imports):
            if name == list_name and imported.file == file:
                return dataclasses.replace(imported, earlier=True)
        return None

    def end(self, import_run: int, summary: ImportSummary) -> None:
        self.runs.append(summary)
        self.busy.discard(self._holding[import_run])

    def load(
        self,
        import_run: int,
        list_name: str,
        file: CandidateFile,
        read: Callable[[], AbstractContextManager[CandidateReading]],
    ) -> FileImport:
        while True:
            with read() as reading:
                rows = iter(reading)
                if self.fail_first_attempts:
                    self.fail_first_attempts -= 1
                    next(rows, None)
                    continue
                staged = list(rows)
                sha256 = reading.sha256
            break
        known = self.candidates.setdefault(list_name, {})
        distinct = {c.id: c for c in staged}
        if len({(c.id, c.form, c.partition) for c in staged}) != len(distinct):
            raise CandidateImportRefusedError(
                "candidate(s) listed more than once with different form or partition"
            )
        changed = sorted(
            cid
            for cid, c in distinct.items()
            if cid in known and (known[cid].form, known[cid].partition) != (c.form, c.partition)
        )
        if changed:
            raise CandidateImportRefusedError(
                f"{len(changed)} candidate(s) already in list {list_name!r} differ in form or "
                f"partition; refusing to change them: {', '.join(changed)}"
            )
        rows_of = Counter(c.partition for c in staged)
        new_of = Counter(c.partition for cid, c in distinct.items() if cid not in known)
        known_of = Counter(c.partition for cid, c in distinct.items() if cid in known)
        for cid, c in distinct.items():
            known.setdefault(cid, c)
        imported = FileImport(
            file,
            len(self.imports) + 1,
            sha256,
            tuple(PartitionCount(p, rows_of[p], new_of[p], known_of[p]) for p in sorted(rows_of)),
        )
        self.imports.append((list_name, imported))
        return imported


class InMemoryCandidateSource:
    """Keeps outcomes per target, as a database-backed source does."""

    def __init__(
        self, partitions: Mapping[str, Sequence[str]], fingerprint: str = "memory"
    ) -> None:
        self._partitions = {key: [CandidateId(c) for c in ids] for key, ids in partitions.items()}
        self._order = sorted(self._partitions)
        self.fingerprint_value = fingerprint
        self.outcomes: dict[str, dict[CandidateId, Outcome]] = {}
        self.error: UnexpectedResponseError | None = None
        self.record_error: UnexpectedResponseError | None = None

    def fingerprint(self) -> str:
        return self.fingerprint_value

    def status(self, target: str, candidate: str) -> OutcomeStatus:
        outcome = self.outcomes.get(target, {}).get(CandidateId(candidate))
        return outcome.status if outcome else OutcomeStatus.PENDING

    def next_pending(
        self, target: Target, after: CandidateCursor | None, limit: int
    ) -> CandidateSlice | None:
        if self.error is not None:
            raise self.error
        start_partition = self._order.index(after.partition) if after else 0
        for p_index in range(start_partition, len(self._order)):
            key = self._order[p_index]
            first = int(after.position) if after and p_index == start_partition else 0
            picked: list[Candidate] = []
            last = first
            for index in range(first, len(self._partitions[key])):
                candidate = self._candidate(target, key, self._partitions[key][index])
                if candidate is None:
                    continue
                picked.append(candidate)
                last = index + 1
                if len(picked) == limit:
                    break
            if picked:
                return CandidateSlice(tuple(picked), CandidateCursor(key, str(last)))
        return None

    def _candidate(
        self, target: Target, partition: str, candidate: CandidateId
    ) -> Candidate | None:
        if self.status(target.name, candidate) is not OutcomeStatus.PENDING:
            return None
        prerequisite = None
        if target.requires is not None:
            prerequisite = self.status(target.requires, candidate)
            if prerequisite not in SATISFIES_PREREQUISITE | {OutcomeStatus.SKIPPED}:
                return None
        return Candidate(candidate, partition, prerequisite=prerequisite)

    def progress(self, target: Target) -> tuple[PartitionProgress, ...]:
        result = []
        for key, ids in self._partitions.items():
            counts = Counter(self.status(target.name, c) for c in ids)
            result.append(
                PartitionProgress(
                    key,
                    len(ids),
                    counts[OutcomeStatus.PURGED],
                    counts[OutcomeStatus.ABSENT],
                    counts[OutcomeStatus.SKIPPED],
                    counts[OutcomeStatus.PENDING],
                )
            )
        return tuple(result)

    def record_outcomes(self, target: Target, outcomes: Sequence[Outcome]) -> None:
        if self.record_error is not None:
            raise self.record_error
        recorded = self.outcomes.setdefault(target.name, {})
        for outcome in outcomes:
            recorded.setdefault(outcome.candidate_id, outcome)

    def purged_population(self, target: Target, partitions: tuple[str, ...]) -> int:
        return sum(
            1
            for key, ids in self._partitions.items()
            if not partitions or key in partitions
            for c in ids
            if self.status(target.name, c) is OutcomeStatus.PURGED
        )

    def purged_candidates(
        self, target: Target, ids: Sequence[CandidateId]
    ) -> tuple[Candidate, ...]:
        partition_of = {c: key for key, cs in self._partitions.items() for c in cs}
        return tuple(
            Candidate(
                c,
                partition_of[c],
                prerequisite=self.status(target.requires, c) if target.requires else None,
            )
            for c in ids
            if self.status(target.name, c) is OutcomeStatus.PURGED
        )

    def next_purged(
        self,
        target: Target,
        scope: VerificationScope,
        sampling: Sampling | None,
        after: CandidateCursor | None,
        limit: int,
    ) -> CheckSlice | None:
        if self.error is not None:
            raise self.error
        start_partition = self._order.index(after.partition) if after else 0
        for p_index in range(start_partition, len(self._order)):
            key = self._order[p_index]
            first = int(after.position) if after and p_index == start_partition else 0
            picked: list[Candidate] = []
            last = first
            for index in range(first, len(self._partitions[key])):
                candidate = self._purged(target, scope, sampling, key, self._partitions[key][index])
                last = index + 1
                if candidate is None:
                    continue
                picked.append(candidate)
                if len(picked) == limit:
                    break
            if picked:
                return CheckSlice(tuple(picked), CandidateCursor(key, str(last)))
        return None

    def _purged(
        self,
        target: Target,
        scope: VerificationScope,
        sampling: Sampling | None,
        partition: str,
        candidate: CandidateId,
    ) -> Candidate | None:
        outcome = self.outcomes.get(target.name, {}).get(candidate)
        if outcome is None or outcome.status is not OutcomeStatus.PURGED:
            return None
        if not scope.covers(partition, outcome.recorded_at):
            return None
        if sampling is not None and sample_key(sampling.seed, candidate) >= sampling.fraction:
            return None
        prerequisite = self.status(target.requires, candidate) if target.requires else None
        return Candidate(candidate, partition, prerequisite=prerequisite)


class InMemoryDocumentStore:
    def __init__(self, documents: Iterable[StoredDocument] = ()) -> None:
        self._documents = {document.id: document for document in documents}
        self._update_seq = len(self._documents)
        self._purge_seq = 0
        self.fetch_calls: list[list[DocumentId]] = []
        self.fetch_concurrency: list[int] = []
        self.purge_calls: list[dict[DocumentId, tuple[Revision, ...]]] = []
        self.before_purge: Callable[[PurgeRequest], None] | None = None
        self.before_fetch: Callable[[Sequence[DocumentId]], None] | None = None
        self.ignore_on_purge: set[DocumentId] = set()
        self.purge_error: UnexpectedResponseError | None = None
        self.fetch_error: UnexpectedResponseError | None = None
        self.info_error: UnexpectedResponseError | None = None
        self.presence_calls: list[list[DocumentId]] = []
        self.presence_error: UnexpectedResponseError | None = None
        self.before_presence: Callable[[Sequence[DocumentId]], None] | None = None
        self.info_calls = 0
        self.limits = COUCHDB_PURGE_DEFAULTS
        self.file_bytes = 1_000_000
        """Live documents take 1000 bytes each; the file only shrinks when set."""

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

    def document_ids(self) -> tuple[DocumentId, ...]:
        return tuple(self._documents)

    def database_info(self) -> DatabaseInfo:
        self.info_calls += 1
        if self.info_error is not None:
            raise self.info_error
        return DatabaseInfo(
            doc_count=sum(1 for d in self._documents.values() if not d.is_deleted),
            doc_del_count=sum(1 for d in self._documents.values() if d.is_deleted),
            update_seq=SequenceNumber(self._update_seq, f"{self._update_seq}-memory"),
            purge_seq=SequenceNumber(self._purge_seq, f"{self._purge_seq}-memory"),
            file_bytes=self.file_bytes,
            active_bytes=1000 * len(self._documents),
        )

    def fetch(
        self, ids: Sequence[DocumentId], concurrency: int = 1
    ) -> Mapping[DocumentId, StoredDocument | None]:
        if self.fetch_error is not None:
            raise self.fetch_error
        if self.before_fetch is not None:
            self.before_fetch(ids)
        self.fetch_calls.append(list(ids))
        self.fetch_concurrency.append(concurrency)
        return {doc_id: self._documents.get(doc_id) for doc_id in ids}

    def presence(self, ids: Sequence[DocumentId], concurrency: int = 1) -> PresenceCheck:
        if self.presence_error is not None:
            raise self.presence_error
        if self.before_presence is not None:
            self.before_presence(ids)
        self.presence_calls.append(list(ids))
        found: dict[DocumentId, Presence | None] = {}
        for doc_id in ids:
            document = self._documents.get(doc_id)
            if document is None:
                found[doc_id] = None
            else:
                leaf = (document.live_leaves or document.leaves)[0]
                found[doc_id] = Presence(leaf.revision, document.is_deleted)
        return PresenceCheck(found, "memory")

    def purge_limits(self) -> PurgeLimits:
        return self.limits

    def purge(self, request: PurgeRequest) -> PurgeResponse:
        if self.limits.split(request) != (request,):
            raise UnexpectedResponseError(f"HTTP 400: {len(request)} documents exceed the limits")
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
        self.sizes: dict[WatchedIndex, int] = {}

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
        size = self.sizes.get(index, 4096)
        if index.kind is IndexKind.VIEW:
            return IndexState(
                index,
                updates_pending=pending,
                update_seq=None,
                purge_seq=purge_seq,
                size_bytes=size,
                active_bytes=size // 2,
            )
        return IndexState(
            index,
            updates_pending=None,
            update_seq=self._store.update_seq - pending,
            purge_seq=purge_seq,
            size_bytes=size,
        )

    def bring_up_to_date(self, index: WatchedIndex) -> None:
        self._seen[index] = (self._store.update_seq, self._store.purge_seq)
        self._lagging_polls[index] = 0
        self.pending.pop(index, None)

    def max_purge_seq_behind(self) -> int:
        return max(
            (self._store.purge_seq - purge_seq for _, purge_seq in self._seen.values()), default=0
        )


class InMemoryIndexUpdater:
    """Brings indexes of the monitor up to date, unless a result is scripted for them.

    ``results`` holds, per index, what its next updates come to; ``seconds`` is how long each
    call takes on the clock.
    """

    def __init__(self, monitor: InMemoryIndexMonitor, clock: FakeClock) -> None:
        self._monitor = monitor
        self._clock = clock
        self.seconds = 0.0
        self.calls: list[tuple[tuple[WatchedIndex, ...], float]] = []
        self.results: dict[WatchedIndex, list[ForcedUpdate]] = {}
        self.after_update: Callable[[], None] | None = None

    def update(
        self, indexes: Sequence[WatchedIndex], timeout_seconds: float
    ) -> tuple[ForcedUpdate, ...]:
        self.calls.append((tuple(indexes), timeout_seconds))
        self._clock.advance(self.seconds)
        updates = tuple(self._update(index) for index in indexes)
        if self.after_update is not None:
            self.after_update()
        return updates

    def _update(self, index: WatchedIndex) -> ForcedUpdate:
        scripted = self.results.get(index)
        if scripted:
            return scripted.pop(0)
        self._monitor.bring_up_to_date(index)
        return ForcedUpdate(index, ForcedUpdateResult.UPDATED, self.seconds)


class InMemoryClusterHealth:
    def __init__(
        self,
        cluster_nodes: tuple[str, ...],
        all_nodes: tuple[str, ...],
        unreachable: tuple[str, ...] = (),
        tasks: tuple[ActiveTask, ...] = (),
    ) -> None:
        self.cluster_nodes = cluster_nodes
        self.all_nodes = all_nodes
        self.unreachable = unreachable
        self.tasks = tasks
        self.task_script: list[tuple[ActiveTask, ...] | UnexpectedResponseError] = []
        """Answers or failures of ``active_tasks``, one per call; then ``tasks``."""
        self.task_error: UnexpectedResponseError | None = None
        self.task_calls = 0
        self.error: UnexpectedResponseError | None = None
        self.calls = 0

    @classmethod
    def healthy(cls, nodes: tuple[str, ...]) -> InMemoryClusterHealth:
        return cls(cluster_nodes=nodes, all_nodes=nodes)

    def active_tasks(self) -> tuple[ActiveTask, ...]:
        self.task_calls += 1
        if self.task_error is not None:
            raise self.task_error
        answer = self.task_script.pop(0) if self.task_script else self.tasks
        if isinstance(answer, UnexpectedResponseError):
            raise answer
        return answer

    def cluster_health(self) -> ClusterHealth:
        self.calls += 1
        if self.error is not None:
            raise self.error
        return ClusterHealth(
            cluster_nodes=self.cluster_nodes,
            all_nodes=self.all_nodes,
            nodes=tuple(
                NodeHealth(name, name not in self.unreachable, 1, 100, 1_000_000)
                for name in self.all_nodes
            ),
            active_tasks=self.tasks,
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
        self.calls = 0

    @classmethod
    def healthy(cls) -> InMemoryApplicationHealth:
        return cls((ProbeSample("/api/info", 50.0, ok=True, detail="200"),))

    def application_health(self) -> ApplicationHealth:
        self.calls += 1
        if self.error is not None:
            raise self.error
        return ApplicationHealth(self.samples, self.sentinel_backlog, self.version)


class InMemoryAuditLog:
    def __init__(self) -> None:
        self.runs: list[RunRecord] = []
        self._records: list[BatchRecord] = []
        self.locked = False
        self.unavailable: AuditLogUnavailableError | None = None

    def records(self) -> tuple[BatchRecord, ...]:
        return tuple(self._records)

    def start_run(self, run: RunRecord) -> None:
        self.runs.append(run)

    def finish_run(self, run: RunRecord) -> None:
        if self.unavailable is not None:
            raise self.unavailable
        self.runs = [run if r.run_id == run.run_id else r for r in self.runs]

    def append(self, record: BatchRecord) -> None:
        if self.unavailable is not None:
            raise self.unavailable
        self._records.append(record)

    def last_batch_number(self) -> int:
        return last_batch_number(self._records)

    def recorded_fingerprint(self) -> str | None:
        return recorded_fingerprint(self._records)

    def latest_run_batches(self, limit: int) -> tuple[BatchRecord, ...]:
        return latest_run_batches(self._records, limit)

    def abandon_unfinished(self, at: datetime) -> tuple[str, ...]:
        closed = tuple(run.run_id for run in self.runs if run.finished_at is None)
        self.runs = [
            dataclasses.replace(run, finished_at=at, stop=abandoned())
            if run.finished_at is None
            else run
            for run in self.runs
        ]
        return closed

    def recent_alerts(self, limit: int) -> tuple[Alert, ...]:
        return alerts_of(self.runs, limit=limit)

    def last_run(self) -> RunRecord | None:
        return self.runs[-1] if self.runs else None

    @contextmanager
    def exclusive(self) -> Iterator[None]:
        if self.locked:
            raise AuditLogBusyError("audit log already held")
        self.locked = True
        try:
            yield
        finally:
            self.locked = False


class InMemoryVerificationLog:
    def __init__(self) -> None:
        self.passes: dict[str, VerificationPass] = {}
        self.runs: list[VerificationRun] = []
        self.findings: list[Finding] = []
        self._pass_of: dict[CandidateId, str] = {}
        self.repairs: dict[CandidateId, Repair] = {}
        self.fail_finish = False

    def latest_pass(self, scope_key: str) -> VerificationPass | None:
        matching = [p for p in self.passes.values() if p.scope.key == scope_key]
        return max(matching, key=lambda p: (p.started_at, p.pass_id), default=None)

    def last_pass(self) -> VerificationPass | None:
        return max(self.passes.values(), key=lambda p: (p.started_at, p.pass_id), default=None)

    def start_pass(self, verification: VerificationPass) -> None:
        self.passes.setdefault(verification.pass_id, verification)

    def record_batch(self, verification: VerificationPass, batch: VerificationBatch) -> None:
        if self.passes[verification.pass_id].cursor != batch.after:
            return
        self.passes[verification.pass_id] = verification
        self.findings.extend(batch.reappeared)
        self._pass_of.update((f.candidate_id, verification.pass_id) for f in batch.reappeared)

    def open_findings(
        self, pass_id: str, after: CandidateCursor | None, limit: int
    ) -> tuple[Finding, ...]:
        start = (after.partition, after.position) if after else ("", "")
        found = sorted(
            (
                f
                for f in self.findings
                if self._pass_of.get(f.candidate_id) == pass_id
                and f.candidate_id not in self.repairs
                and (f.partition, f.candidate_id) > start
            ),
            key=lambda f: (f.partition, f.candidate_id),
        )
        return tuple(found[:limit])

    def record_repairs(self, verification: VerificationPass, repairs: Sequence[Repair]) -> None:
        reappeared = {f.candidate_id for f in self.findings if f.status is FindingStatus.REAPPEARED}
        for repair in repairs:
            if repair.candidate_id in reappeared:
                self.repairs.setdefault(repair.candidate_id, repair)
        self.passes[verification.pass_id] = verification

    def finish_pass(self, verification: VerificationPass) -> None:
        self.passes[verification.pass_id] = verification

    def start_run(self, run: VerificationRun) -> None:
        self.runs.append(run)

    def finish_run(self, run: VerificationRun) -> None:
        if self.fail_finish:
            raise AuditLogUnavailableError("records unavailable")
        self.runs = [run if r.run_id == run.run_id else r for r in self.runs]

    def abandon_unfinished(self, at: datetime) -> tuple[str, ...]:
        closed = tuple(run.run_id for run in self.runs if run.finished_at is None)
        self.runs = [
            dataclasses.replace(run, finished_at=at, stop=abandoned())
            if run.finished_at is None
            else run
            for run in self.runs
        ]
        return closed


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
        self.advance(seconds)

    def advance(self, seconds: float) -> None:
        """Time that passes without anyone sleeping."""
        self._monotonic += seconds
        self._now += timedelta(seconds=seconds)
