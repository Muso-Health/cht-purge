import dataclasses
import re
import time
from pathlib import Path

import psycopg
import pytest

from cht_purge.adapters.memory import FakeClock
from cht_purge.adapters.postgresql import (
    Database,
    DatabaseUnavailableError,
    LockLostError,
    PostgresAuditLog,
    PostgresCandidateSource,
)
from cht_purge.application.ports import AuditLogUnavailableError
from cht_purge.domain.audit import RunRecord
from cht_purge.domain.identifiers import CandidateId, DocumentIdTemplate
from cht_purge.domain.outcomes import Outcome, OutcomeStatus
from cht_purge.domain.run import RunMode
from cht_purge.domain.stop import Stop, StopReason
from cht_purge.domain.targets import Target
from tests.adapters.test_jsonl_audit import T0, full_record
from tests.postgresql import load_csv

LIST = "big"
DOCUMENT = Target("document", "medic", DocumentIdTemplate("{candidate_id}"))
INFO = Target("info", "medic-sentinel", DocumentIdTemplate("{candidate_id}-info"), "document")
SCALE = 200_000


def kill_session(database_url: str, database: Database) -> None:
    pid = database.connection.info.backend_pid
    with psycopg.connect(database_url, autocommit=True) as admin:
        admin.execute("SELECT pg_terminate_backend(%s)", (pid,))


def outcome(candidate: str, status: OutcomeStatus) -> Outcome:
    return Outcome(CandidateId(candidate), "document", status, "why", "run", 1, T0)


@pytest.fixture
def source(database: Database, tmp_path: Path) -> PostgresCandidateSource:
    path = tmp_path / "c.csv"
    path.write_text("id,partition\na,2019\nb,2019\nc,2020\n", encoding="utf-8")
    load_csv(database, LIST, path, FakeClock(T0))
    source = PostgresCandidateSource(database, LIST)
    source.register(DOCUMENT)
    return source


class TestReconnection:
    def test_work_continues_on_a_new_session(
        self, database: Database, source: PostgresCandidateSource, database_url: str
    ) -> None:
        kill_session(database_url, database)
        source.record_outcomes(DOCUMENT, [outcome("a", OutcomeStatus.PURGED)])
        assert database.reconnections == 1
        assert source.progress(DOCUMENT)[0].purged == 1

    def test_the_run_lock_is_taken_back_after_reconnecting(
        self, database: Database, source: PostgresCandidateSource, database_url: str, schema: str
    ) -> None:
        audit = PostgresAuditLog(database, LIST, "document")
        with audit.exclusive():
            kill_session(database_url, database)
            assert audit.last_run() is None
            with Database(database_url, schema) as rival:
                busy = PostgresAuditLog(rival, LIST, "document")
                with pytest.raises(Exception, match="another run"), busy.exclusive():
                    pass

    def test_a_lock_taken_meanwhile_by_another_session_is_lost(
        self, database: Database, source: PostgresCandidateSource, database_url: str, schema: str
    ) -> None:
        audit = PostgresAuditLog(database, LIST, "document")
        with Database(database_url, schema) as rival, audit.exclusive():
            kill_session(database_url, database)
            assert rival.try_lock(f"cht_purge:run:{LIST}:document")
            with pytest.raises(LockLostError) as raised:
                audit.last_run()
            assert isinstance(raised.value, AuditLogUnavailableError)

    def test_gives_up_after_bounded_attempts(
        self, database_url: str, schema: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        sleeps: list[float] = []
        database = Database(
            database_url, schema, attempts=3, delay_seconds=1.0, sleep=sleeps.append
        )
        audit = PostgresAuditLog(database, LIST, "document")
        kill_session(database_url, database)
        monkeypatch.setattr(database, "_dsn", "postgresql://nobody@127.0.0.1:1/none")
        with pytest.raises(DatabaseUnavailableError) as raised:
            audit.last_batch_number()
        assert isinstance(raised.value, AuditLogUnavailableError)
        assert sleeps == [1.0, 2.0, 4.0]
        database.close()

    def test_append_is_safe_to_repeat(
        self, database: Database, source: PostgresCandidateSource
    ) -> None:
        audit = PostgresAuditLog(database, LIST, "document")
        record = full_record(1)
        audit.start_run(RunRecord(record.run_id, "document", RunMode.EXECUTE, 1, T0, "x"))
        audit.start_run(RunRecord(record.run_id, "document", RunMode.EXECUTE, 1, T0, "x"))
        audit.append(record)
        audit.append(record)
        assert audit.latest_run_batches(10) == (record,)


class TestAbandonedRuns:
    def test_unfinished_runs_are_closed_with_a_reason(
        self, database: Database, source: PostgresCandidateSource
    ) -> None:
        audit = PostgresAuditLog(database, LIST, "document")
        audit.start_run(RunRecord("r1", "document", RunMode.EXECUTE, 1, T0, "x"))
        assert audit.abandon_unfinished(T0.replace(hour=10)) == ("r1",)
        run = audit.last_run()
        assert run is not None
        assert run.stop is not None
        assert run.stop.reason is StopReason.ABANDONED
        assert [a.run_id for a in audit.recent_alerts(5)] == ["r1"]
        assert audit.abandon_unfinished(T0) == ()


class TestCounters:
    def test_counters_always_match_the_outcomes(
        self, database: Database, source: PostgresCandidateSource, tmp_path: Path
    ) -> None:
        source.record_outcomes(
            DOCUMENT, [outcome("a", OutcomeStatus.PURGED), outcome("c", OutcomeStatus.SKIPPED)]
        )
        source.record_outcomes(DOCUMENT, [outcome("a", OutcomeStatus.ABSENT)])
        source.register(INFO)
        more = tmp_path / "more.csv"
        more.write_text("id,partition\nd,2020\ne,2021\n", encoding="utf-8")
        load_csv(database, LIST, more, FakeClock(T0))
        counted = database.connection.execute(
            "SELECT target, partition, status, n FROM outcome_count WHERE n > 0 ORDER BY 1, 2, 3"
        ).fetchall()
        recounted = database.connection.execute(
            "SELECT target, partition, status, count(*) FROM outcome GROUP BY 1, 2, 3"
            " ORDER BY 1, 2, 3"
        ).fetchall()
        assert counted == recounted
        assert [p.total for p in source.progress(INFO)] == [2, 2, 1]


class TestScale:
    def test_registration_is_set_based_and_status_reads_counters(self, database: Database) -> None:
        with database.connection.transaction():
            database.connection.execute("INSERT INTO candidate_list (name) VALUES (%s)", (LIST,))
            database.connection.execute(
                "INSERT INTO candidate_import (id, list, source, file_sha256, started_at)"
                " VALUES (1, %s, 'synthetic', '', now())",
                (LIST,),
            )
            database.connection.execute(
                "INSERT INTO candidate (list, candidate_id, form, partition, import_id)"
                " SELECT %s, md5(i::text), 'f', (2015 + i %% 8)::text, 1"
                " FROM generate_series(1, %s) i",
                (LIST, SCALE),
            )
            database.connection.execute(
                "INSERT INTO partition_size SELECT list, partition, count(*) FROM candidate"
                " GROUP BY 1, 2"
            )
        database.connection.execute("ANALYZE candidate")
        source = PostgresCandidateSource(database, LIST)

        started = time.perf_counter()
        source.register(DOCUMENT)
        registration = time.perf_counter() - started

        started = time.perf_counter()
        progress = source.progress(DOCUMENT)
        reading = time.perf_counter() - started

        print(f"register {SCALE}: {registration:.2f} s, progress: {reading * 1000:.1f} ms")
        assert sum(p.pending for p in progress) == SCALE
        assert registration < 0.5, f"registering {SCALE} candidates took {registration:.1f} s"
        assert reading < 0.5, f"reading progress took {reading:.2f} s"
        plan = database.connection.execute(
            "EXPLAIN SELECT * FROM progress WHERE list = %s AND target = 'document'", (LIST,)
        ).fetchall()
        assert not any(re.search(r"\bon (outcome|candidate)\b(?!_)", row[0]) for row in plan)

        started = time.perf_counter()
        batch = source.next_pending(DOCUMENT, None, 100)
        assert batch is not None
        assert time.perf_counter() - started < 0.5

        settle = SCALE // 2
        database.connection.execute(
            "INSERT INTO outcome (list, target, candidate_id, partition, status, recorded_at)"
            " SELECT list, 'document', candidate_id, partition, 'purged', now() FROM ("
            " SELECT * FROM candidate WHERE list = %s ORDER BY partition, candidate_id"
            " LIMIT %s) settled",
            (LIST, settle),
        )
        first = source.next_pending(DOCUMENT, None, 100)
        assert first is not None
        started = time.perf_counter()
        again = source.next_pending(DOCUMENT, None, 100)
        assert again == first
        assert time.perf_counter() - started < 0.05, "a run start must not rescan settled ones"


TIGHT_SESSION = "-c work_mem=64kB -c temp_file_limit=2MB"
STORED = 300_000
FILE_ROWS = 5_000


def store_synthetic(
    database: Database, list_name: str, count: int, *, analyze: bool = True
) -> None:
    """``count`` candidates c0000001... in partitions 2015-2022, loaded by one earlier import."""
    with database.connection.transaction():
        database.connection.execute(
            "INSERT INTO candidate_list (name) VALUES (%s) ON CONFLICT DO NOTHING", (list_name,)
        )
        database.connection.execute(
            "INSERT INTO candidate_import (id, list, source, file_sha256, started_at,"
            " finished_at) VALUES (1000000, %s, 'synthetic', '', now(), now())",
            (list_name,),
        )
        database.connection.execute(
            "INSERT INTO candidate (list, candidate_id, form, partition, import_id)"
            " SELECT %s, 'c' || lpad(i::text, 8, '0'), 'f', (2015 + i %% 8)::text, 1000000"
            " FROM generate_series(1, %s) i",
            (list_name, count),
        )
        database.connection.execute(
            "INSERT INTO partition_size SELECT list, partition, count(*) FROM candidate"
            " GROUP BY 1, 2"
        )
    if analyze:
        database.connection.execute("ANALYZE candidate")


def candidate_reads(database_url: str, schema: str, inserted: int) -> tuple[int, int]:
    """Rows inserted into and read from the candidate table so far, once the statistics show
    ``inserted`` rows and have stopped changing: PostgreSQL 14 reports them with a delay."""
    query = (
        "SELECT n_tup_ins, coalesce(seq_tup_read, 0) + coalesce(idx_tup_fetch, 0)"
        " FROM pg_stat_user_tables WHERE schemaname = %s AND relname = 'candidate'"
    )
    seen: tuple[int, int] | None = None
    unchanged = 0
    with psycopg.connect(database_url, autocommit=True) as observer:
        for _ in range(100):
            row = observer.execute(query, (schema,)).fetchone()
            current = (int(row[0]), int(row[1])) if row is not None else None
            unchanged = unchanged + 1 if current is not None and current == seen else 0
            seen = current
            if seen is not None and seen[0] >= inserted and unchanged >= STATS_SETTLED_POLLS:
                return seen
            observer.execute("SELECT pg_stat_clear_snapshot()")
            time.sleep(0.1)
    raise AssertionError("the table statistics never showed the inserted candidates")


STATS_SETTLED_POLLS = 8


class TestImportAtScale:
    def test_a_file_costs_temporary_space_in_proportion_to_itself(
        self, database: Database, database_url: str, schema: str, tmp_path: Path
    ) -> None:
        store_synthetic(database, LIST, STORED)
        known = [f"c{i:08d}" for i in range(1, FILE_ROWS // 2 + 1)]
        new = [f"n{i:08d}" for i in range(FILE_ROWS // 2)]
        path = tmp_path / "more.csv"
        path.write_text(
            "id,form,partition\n"
            + "".join(f"{c},f,{2015 + int(c[1:]) % 8}\n" for c in known)
            + "".join(f"{c},f,2016\n" for c in new),
            encoding="utf-8",
        )
        before = candidate_reads(database_url, schema, 0)
        tight = psycopg.conninfo.make_conninfo(database_url, options=TIGHT_SESSION)
        with Database(tight, schema) as limited:
            imported = load_csv(limited, LIST, path, FakeClock(T0))
        assert (imported.new, imported.known) == (len(new), len(known))
        after = candidate_reads(database_url, schema, before[0] + len(new))
        assert after[1] - before[1] < 4 * FILE_ROWS, "the import read the stored candidates"
        (total,) = database.connection.execute(
            "SELECT sum(candidates) FROM partition_size WHERE list = %s", (LIST,)
        ).fetchone() or (0,)
        assert total == STORED + len(new)


SETTLED = 100_000
RUN_BATCHES = 8
"""More than the executions after which the driver prepares a statement."""


def settle_synthetic(database: Database, list_name: str, count: int) -> None:
    """The first ``count`` candidates in run order are purged; no frontier is recorded, so a run
    has to walk past every one of them."""
    database.connection.execute(
        "INSERT INTO outcome (list, target, candidate_id, partition, status, recorded_at)"
        " SELECT list, 'document', candidate_id, partition, 'purged', now() FROM candidate"
        " WHERE list = %s ORDER BY partition, candidate_id LIMIT %s",
        (list_name, count),
    )
    database.connection.execute(
        "INSERT INTO outcome_count SELECT list, target, partition, status, count(*) FROM outcome"
        " GROUP BY 1, 2, 3, 4"
    )


class TestRunAtScale:
    """Every statement of a run, in the order it makes them, in a session that allows almost no
    temporary space: one that sorted or hashed the candidates would be refused."""

    @pytest.mark.parametrize("analyzed", [True, False], ids=["statistics", "no-statistics"])
    def test_a_run_needs_no_temporary_space(
        self, database: Database, database_url: str, schema: str, analyzed: bool
    ) -> None:
        for table in ("candidate", "outcome"):
            database.connection.execute(
                f"ALTER TABLE {table} SET (autovacuum_enabled = false)".encode()
            )
        store_synthetic(database, LIST, STORED, analyze=analyzed)
        PostgresCandidateSource(database, LIST).register(DOCUMENT)
        settle_synthetic(database, LIST, SETTLED)
        if analyzed:
            database.connection.execute("ANALYZE outcome")

        tight = psycopg.conninfo.make_conninfo(database_url, options=TIGHT_SESSION)
        with Database(tight, schema) as limited:
            with pytest.raises(psycopg.errors.ConfigurationLimitExceeded, match="temp_file_limit"):
                limited.connection.execute("SELECT * FROM candidate ORDER BY form, candidate_id")
            for target, first in ((DOCUMENT, SETTLED), (INFO, 0)):
                assert self.run(limited, target) == RUN_BATCHES * 100
                (partition, position) = database.connection.execute(
                    "SELECT partition, candidate_id FROM candidate WHERE list = %s"
                    " ORDER BY partition, candidate_id OFFSET %s LIMIT 1",
                    (LIST, first),
                ).fetchone() or ("", "")
                assert database.connection.execute(
                    "SELECT frontier_partition, frontier_candidate FROM target"
                    " WHERE list = %s AND name = %s",
                    (LIST, target.name),
                ).fetchone() == (partition, position)

    @staticmethod
    def run(database: Database, target: Target) -> int:
        """Start, batches and end of one run; the candidates it settled."""
        source = PostgresCandidateSource(database, LIST)
        source.register(target)
        audit = PostgresAuditLog(database, LIST, target.name)
        settled = 0
        with audit.exclusive():
            audit.abandon_unfinished(T0)
            last = audit.last_batch_number()
            audit.recorded_fingerprint()
            template = full_record(1)
            started = RunRecord(
                template.run_id, target.name, RunMode.EXECUTE, RUN_BATCHES, T0, source.fingerprint()
            )
            audit.start_run(started)
            cursor = None
            for number in range(last + 1, last + RUN_BATCHES + 1):
                candidates = source.next_pending(target, cursor, 100)
                assert candidates is not None
                source.record_outcomes(
                    target,
                    [
                        Outcome(
                            c, target.name, OutcomeStatus.PURGED, "", started.run_id, number, T0
                        )
                        for c in candidates.ids
                    ],
                )
                audit.append(dataclasses.replace(template, batch_number=number))
                cursor = candidates.cursor
                settled += len(candidates.ids)
            stop = Stop(StopReason.MAX_BATCHES_REACHED, "done")
            audit.finish_run(dataclasses.replace(started, finished_at=T0, stop=stop))
        return settled
