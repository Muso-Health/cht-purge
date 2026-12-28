"""A complete set of in-memory adapters wired to the use cases."""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from cht_purge.adapters.memory import (
    FakeClock,
    InMemoryApplicationHealth,
    InMemoryAuditLog,
    InMemoryCandidateSource,
    InMemoryClusterHealth,
    InMemoryDocumentStore,
    InMemoryIndexMonitor,
    InMemoryIndexUpdater,
    InMemoryVerificationLog,
)
from cht_purge.adapters.retries import RetryRecorder
from cht_purge.application.settings import PurgeSettings, VerificationSettings
from cht_purge.application.use_cases import (
    CheckHealth,
    ExecuteNextBatch,
    PlanRun,
    ReportStatus,
    RunUntilStopped,
    VerifyPurged,
)
from cht_purge.domain.audit import BatchRecord
from cht_purge.domain.batch import BatchSize
from cht_purge.domain.documents import Leaf, StoredDocument
from cht_purge.domain.eligibility import EligibilityPolicy, FieldEquals
from cht_purge.domain.health import HealthThresholds
from cht_purge.domain.identifiers import CandidateId, DocumentId, DocumentIdTemplate, Revision
from cht_purge.domain.indexes import CatchUpPolicy, PollSchedule, WatchedIndex
from cht_purge.domain.outcomes import Outcome, OutcomeStatus
from cht_purge.domain.pace import Pace
from cht_purge.domain.run import RunMode
from cht_purge.domain.targets import Target

DOCUMENT = Target("document", "medic", DocumentIdTemplate("{candidate_id}"))
INFO = Target("info", "medic", DocumentIdTemplate("{candidate_id}-info"), requires="document")
VIEW = WatchedIndex.view("medic")
NOUVEAU = WatchedIndex.nouveau("medic", "contacts")


def eligible(doc_id: str, *, conflict: bool = False) -> StoredDocument:
    leaves = [Leaf(Revision(f"2-{doc_id}"), False, {"type": "data_record"})]
    if conflict:
        leaves.append(Leaf(Revision(f"2-{doc_id}c"), False, {"type": "data_record"}))
    leaves.append(Leaf(Revision(f"3-{doc_id}d"), True, {}))
    return StoredDocument(DocumentId(doc_id), tuple(leaves))


def ineligible(doc_id: str) -> StoredDocument:
    return StoredDocument(DocumentId(doc_id), (Leaf(Revision("1-x"), False, {"type": "person"}),))


def settings(**overrides: Any) -> PurgeSettings:
    base = PurgeSettings(
        target=DOCUMENT,
        policy=EligibilityPolicy((FieldEquals("type", "data_record"),)),
        pace=Pace(BatchSize(2), 30.0, 1),
        indexes=(VIEW, NOUVEAU),
        catch_up=CatchUpPolicy(tolerance=0, compare_purge_seq=True, rebuild_threshold=1000),
        polling=PollSchedule.fixed(5.0),
        catch_up_timeout_seconds=60.0,
        health=HealthThresholds(
            max_response_time_ms=1000,
            max_error_rate=0.0,
            max_sentinel_backlog=100,
            expected_nodes=2,
            rebuild_pending_changes=1000,
        ),
    )
    return dataclasses.replace(base, **overrides)


@dataclass
class World:
    partitions: dict[str, list[str]] = field(
        default_factory=lambda: {"2019": ["a", "b", "c"], "2020": ["d", "e"]}
    )
    documents: list[StoredDocument] = field(default_factory=lambda: [eligible(i) for i in "abcde"])
    config: PurgeSettings = field(default_factory=settings)

    def __post_init__(self) -> None:
        self.clock = FakeClock(datetime(2026, 3, 1, 9, 0, tzinfo=UTC))
        self.source = InMemoryCandidateSource(self.partitions)
        self.store = InMemoryDocumentStore(self.documents)
        self.monitor = InMemoryIndexMonitor(self.store)
        self.updater = InMemoryIndexUpdater(self.monitor, self.clock)
        self.cluster = InMemoryClusterHealth.healthy(("couchdb@a", "couchdb@b"))
        self.application = InMemoryApplicationHealth.healthy()
        self.audit = InMemoryAuditLog()
        self.verification_log = InMemoryVerificationLog()
        self.verification_settings = VerificationSettings(check_size=100, pause_seconds=2.0)
        self.retries = RetryRecorder()

    def plan(self) -> PlanRun:
        return PlanRun(self.source, self.audit, self.clock, self.config)

    def check_health(self) -> CheckHealth:
        return CheckHealth(
            self.store, self.monitor, self.cluster, self.application, self.clock, self.config
        )

    def execute_batch(self) -> ExecuteNextBatch:
        return ExecuteNextBatch(
            self.source,
            self.store,
            self.monitor,
            self.cluster,
            self.application,
            self.audit,
            self.clock,
            self.config,
            retries=self.retries,
            updater=self.updater,
        )

    def runner(self) -> RunUntilStopped:
        return RunUntilStopped(
            self.plan(),
            self.execute_batch(),
            self.check_health(),
            self.source,
            self.audit,
            self.clock,
            self.config,
            cluster=self.cluster,
            store=self.store,
            monitor=self.monitor,
            retries=self.retries,
        )

    def status(self) -> ReportStatus:
        return ReportStatus(self.source, self.audit, self.clock, self.config)

    def verifier(self) -> VerifyPurged:
        return VerifyPurged(
            self.source,
            self.store,
            self.verification_log,
            self.audit,
            self.check_health(),
            self.cluster,
            self.application,
            self.clock,
            self.config,
            self.verification_settings,
            plan=self.plan(),
            execute_batch=self.execute_batch(),
            retries=self.retries,
        )

    def execute_batch_once(self) -> tuple[BatchRecord, ...]:
        return self.runner().execute(RunMode.EXECUTE, max_batches=1).records

    def mark_purged(self, ids: list[str], target: Target = DOCUMENT) -> None:
        self.source.record_outcomes(
            target,
            [
                Outcome(
                    CandidateId(i), target.name, OutcomeStatus.PURGED, "", "r0", 1, self.clock.now()
                )
                for i in ids
            ],
        )
