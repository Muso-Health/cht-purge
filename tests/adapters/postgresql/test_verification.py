import dataclasses
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from cht_purge.adapters.memory import FakeClock
from cht_purge.adapters.postgresql import (
    Database,
    PostgresCandidateSource,
    PostgresVerificationLog,
    import_candidates,
)
from cht_purge.domain.candidates import CandidateCursor
from cht_purge.domain.identifiers import CandidateId, DocumentId, DocumentIdTemplate, Revision
from cht_purge.domain.outcomes import Outcome, OutcomeStatus
from cht_purge.domain.run import RunMode
from cht_purge.domain.stop import Stop, StopReason
from cht_purge.domain.targets import Target
from cht_purge.domain.verification import (
    Finding,
    FindingStatus,
    Repair,
    RepairStatus,
    SampleSpec,
    Sampling,
    VerificationBatch,
    VerificationPass,
    VerificationRun,
    VerificationScope,
)
from tests.adapters.test_jsonl_audit import T0

LIST = "old-reports"
DOCUMENT = Target("document", "medic", DocumentIdTemplate("{candidate_id}"))
INFO = Target("info", "medic-sentinel", DocumentIdTemplate("{candidate_id}-info"), "document")
IDS = {"2019": ["a", "b", "c", "d"], "2020": ["e", "f"]}


@pytest.fixture
def source(database: Database, tmp_path: Path) -> PostgresCandidateSource:
    path = tmp_path / "candidates.csv"
    rows = [f"{c},{p}" for p, ids in IDS.items() for c in ids]
    path.write_text("id,partition\n" + "\n".join(rows) + "\n", encoding="utf-8")
    import_candidates(database, LIST, path, FakeClock(T0))
    source = PostgresCandidateSource(database, LIST)
    source.register(DOCUMENT)
    statuses = {"a": "purged", "b": "absent", "c": "purged", "d": "purged", "e": "purged"}
    source.record_outcomes(
        DOCUMENT,
        [
            Outcome(
                CandidateId(c), "document", OutcomeStatus(s), "", "r1", 1, T0 + timedelta(hours=i)
            )
            for i, (c, s) in enumerate(statuses.items())
        ],
    )
    return source


@pytest.fixture
def log(source: PostgresCandidateSource, database: Database) -> PostgresVerificationLog:
    return PostgresVerificationLog(database, LIST, DOCUMENT.name)


def ids(
    source: PostgresCandidateSource,
    scope: VerificationScope,
    *,
    limit: int = 100,
    sampling: Sampling | None = None,
    target: Target = DOCUMENT,
) -> list[list[str]]:
    slices: list[list[str]] = []
    after = None
    while (found := source.next_purged(target, scope, sampling, after, limit)) is not None:
        slices.append([str(c.id) for c in found.candidates])
        after = found.cursor
    return slices


class TestPurgedCandidates:
    def test_only_purged_in_order_one_partition_per_slice(
        self, source: PostgresCandidateSource
    ) -> None:
        assert ids(source, VerificationScope()) == [["a", "c", "d"], ["e"]]
        assert ids(source, VerificationScope(), limit=2) == [["a", "c"], ["d"], ["e"]]

    def test_partitions_and_purge_time(self, source: PostgresCandidateSource) -> None:
        assert ids(source, VerificationScope(partitions=("2020",))) == [["e"]]
        scope = VerificationScope(
            purged_after=T0 + timedelta(hours=2), purged_before=T0 + timedelta(hours=4)
        )
        assert ids(source, scope) == [["c", "d"]]

    def test_population_reads_counters(self, source: PostgresCandidateSource) -> None:
        assert source.purged_population(DOCUMENT, ()) == 4
        assert source.purged_population(DOCUMENT, ("2019",)) == 3

    def test_a_sample_is_stable_per_seed(self, source: PostgresCandidateSource) -> None:
        everything = ids(source, VerificationScope(), sampling=Sampling(1.0, 7, None))
        assert everything == [["a", "c", "d"], ["e"]]
        half = ids(source, VerificationScope(), sampling=Sampling(0.5, 7, None))
        assert half == ids(source, VerificationScope(), sampling=Sampling(0.5, 7, None))
        assert {c for s in half for c in s} <= {"a", "c", "d", "e"}

    def test_related_target_carries_the_prerequisite(self, source: PostgresCandidateSource) -> None:
        source.register(INFO)
        source.record_outcomes(
            INFO, [Outcome(CandidateId("a"), "info", OutcomeStatus.PURGED, "", "r2", 1, T0)]
        )
        found = source.next_purged(INFO, VerificationScope(), None, None, 10)
        assert found is not None
        assert [(c.id, c.prerequisite) for c in found.candidates] == [("a", OutcomeStatus.PURGED)]

    def test_large_sample_stays_spread(self, database: Database, tmp_path: Path) -> None:
        path = tmp_path / "many.csv"
        path.write_text(
            "id,partition\n" + "".join(f"c{i:05d},2019\n" for i in range(5000)), encoding="utf-8"
        )
        import_candidates(database, "many", path, FakeClock(T0))
        many = PostgresCandidateSource(database, "many")
        many.register(DOCUMENT)
        many.record_outcomes(
            DOCUMENT,
            [
                Outcome(CandidateId(f"c{i:05d}"), "document", OutcomeStatus.PURGED, "", "r", 1, T0)
                for i in range(5000)
            ],
        )
        picked = [
            c for s in ids(many, VerificationScope(), sampling=Sampling(0.1, 3, None)) for c in s
        ]
        assert 350 < len(picked) < 650
        assert picked[0] < "c01000"
        assert picked[-1] > "c04000"


def a_pass(scope: VerificationScope | None = None) -> VerificationPass:
    scope = scope or VerificationScope(partitions=("2019",), sample=SampleSpec(size=2))
    return VerificationPass("p1", "document", scope, Sampling(0.5, 11, 2), T0)


def reappeared(candidate: str, partition: str = "2019") -> Finding:
    return Finding(
        CandidateId(candidate),
        partition,
        DocumentId(candidate),
        FindingStatus.REAPPEARED,
        Revision("5-x"),
        False,
        T0 + timedelta(minutes=1),
    )


def absent(candidate: str, partition: str = "2019") -> Finding:
    return Finding(
        CandidateId(candidate),
        partition,
        DocumentId(candidate),
        FindingStatus.ABSENT,
        None,
        False,
        T0 + timedelta(minutes=1),
    )


def a_batch(
    verification: VerificationPass, findings: tuple[Finding, ...], cursor: str, run_id: str = "v1"
) -> VerificationBatch:
    return VerificationBatch(
        pass_id=verification.pass_id,
        run_id=run_id,
        partition="2019",
        after=verification.cursor,
        cursor=CandidateCursor("2019", cursor),
        findings=findings,
        started_at=T0,
        finished_at=T0 + timedelta(minutes=1),
        check_seconds=0.4,
        check_method="bulk",
        health=None,
        stop=None,
    )


def query(database: Database, sql: str) -> list[tuple[Any, ...]]:
    return database.run(lambda c: c.execute(sql.encode()).fetchall())


class TestVerificationLog:
    def test_passes_round_trip(self, log: PostgresVerificationLog) -> None:
        assert log.last_pass() is None
        verification = a_pass()
        log.start_pass(verification)
        assert log.latest_pass(verification.scope.key) == verification
        assert log.latest_pass(VerificationScope().key) is None
        assert log.last_pass() == verification

    def test_a_batch_is_recorded_once(
        self, log: PostgresVerificationLog, database: Database
    ) -> None:
        verification = a_pass()
        log.start_pass(verification)
        log.start_run(VerificationRun("v1", "p1", "document", None, T0))
        findings = (absent("a"), reappeared("c"))
        batch = a_batch(verification, findings, "c")
        advanced = verification.advance(findings, batch.cursor, "bulk")
        log.record_batch(advanced, batch)
        log.record_batch(advanced, batch)
        assert log.latest_pass(verification.scope.key) == advanced
        assert query(database, "SELECT candidate_id, revision FROM verification_finding") == [
            ("c", "5-x")
        ]
        assert query(
            database,
            "SELECT partition, checked, absent, reappeared FROM report_verification_partitions",
        ) == [("2019", 2, 1, 1)]
        assert query(database, "SELECT count(*) FROM report_verification_checks") == [(1,)]

    def test_repairs_close_open_findings_once(
        self, log: PostgresVerificationLog, database: Database
    ) -> None:
        verification = a_pass()
        log.start_pass(verification)
        log.start_run(VerificationRun("v1", "p1", "document", None, T0))
        findings = (reappeared("a"), reappeared("c"))
        batch = a_batch(verification, findings, "c")
        verification = verification.advance(findings, batch.cursor, "bulk")
        log.record_batch(verification, batch)
        repairs = (
            Repair(CandidateId("a"), RepairStatus.REPAIRED, "", T0),
            Repair(CandidateId("c"), RepairStatus.LEFT_ALONE, "ineligible: type", T0),
        )
        verification = verification.apply_repairs(repairs)
        log.record_repairs(verification, repairs)
        log.record_repairs(verification, repairs)
        assert query(
            database,
            "SELECT candidate_id, repair, repair_detail FROM report_reappeared ORDER BY 2",
        ) == [("c", "left_alone", "ineligible: type"), ("a", "repaired", None)]
        stored = log.latest_pass(verification.scope.key)
        assert stored is not None
        assert (stored.repaired, stored.left_alone, stored.open_reappeared) == (1, 1, 0)

    def test_runs_and_abandon(self, log: PostgresVerificationLog, database: Database) -> None:
        log.start_pass(a_pass())
        log.start_run(VerificationRun("v1", "p1", "document", RunMode.EXECUTE, T0))
        assert log.abandon_unfinished(T0 + timedelta(hours=1)) == ("v1",)
        assert query(database, "SELECT run_end, stop_reason FROM report_verification_runs") == [
            ("alarm", "abandoned")
        ]
        log.start_run(VerificationRun("v2", "p1", "document", None, T0))
        log.finish_run(
            VerificationRun(
                "v2",
                "p1",
                "document",
                None,
                T0,
                T0 + timedelta(hours=2),
                Stop(StopReason.CANDIDATES_EXHAUSTED, "done"),
                4,
                1,
                0,
            )
        )
        assert query(
            database,
            "SELECT run_end, checked, reappeared FROM report_verification_runs WHERE run_id = 'v2'",
        ) == [("finished", 4, 1)]

    def test_status_view_shows_the_latest_pass(
        self, log: PostgresVerificationLog, database: Database
    ) -> None:
        verification = a_pass()
        log.start_pass(verification)
        log.start_run(VerificationRun("v1", "p1", "document", None, T0))
        findings = (reappeared("a"),)
        batch = a_batch(verification, findings, "a")
        verification = verification.advance(findings, batch.cursor, "bulk")
        log.record_batch(verification, batch)
        log.finish_pass(verification.finish(T0 + timedelta(hours=1)))
        assert query(
            database,
            "SELECT target, last_pass_complete, checked, open_reappeared, last_run_end"
            " FROM report_verification_status",
        ) == [("document", True, 1, 1, "running")]
        passes = query(
            database, "SELECT complete, absent, sample_size FROM report_verification_passes"
        )
        assert passes == [(True, 0, 2)]

    def test_scope_round_trips_with_times_and_percent(self, log: PostgresVerificationLog) -> None:
        scope = VerificationScope(
            purged_after=T0,
            purged_before=T0 + timedelta(days=1),
            sample=SampleSpec(percent=2.5),
        )
        verification = dataclasses.replace(a_pass(scope), sampling=Sampling(0.025, 9, None))
        log.start_pass(verification)
        assert log.latest_pass(scope.key) == verification


class TestRepairSupport:
    def test_purged_candidates_in_order_with_prerequisite(
        self, source: PostgresCandidateSource
    ) -> None:
        found = source.purged_candidates(
            DOCUMENT, [CandidateId("e"), CandidateId("b"), CandidateId("a")]
        )
        assert [(c.id, c.partition) for c in found] == [("e", "2020"), ("a", "2019")]

    def test_open_findings_page_through_what_is_not_closed(
        self, log: PostgresVerificationLog
    ) -> None:
        verification = a_pass(VerificationScope())
        log.start_pass(verification)
        log.start_run(VerificationRun("v1", "p1", "document", None, T0))
        findings = (reappeared("a"), reappeared("c"), reappeared("d"))
        batch = a_batch(verification, findings, "d")
        verification = verification.advance(findings, batch.cursor, "bulk")
        log.record_batch(verification, batch)
        later = dataclasses.replace(
            a_batch(verification, (reappeared("e", "2020"),), "e"),
            partition="2020",
            cursor=CandidateCursor("2020", "e"),
        )
        log.record_batch(verification.advance(later.findings, later.cursor, "bulk"), later)
        log.record_repairs(verification, (Repair(CandidateId("c"), RepairStatus.REPAIRED, "", T0),))
        first = log.open_findings("p1", None, 1)
        assert [f.candidate_id for f in first] == ["a"]
        assert first[0] == reappeared("a")
        rest = log.open_findings("p1", CandidateCursor("2019", "a"), 10)
        assert [(f.partition, f.candidate_id) for f in rest] == [("2019", "d"), ("2020", "e")]
        assert log.open_findings("other", None, 10) == ()
