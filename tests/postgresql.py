"""Fixtures for tests that need a real, disposable PostgreSQL database.

Set CHT_PURGE_TEST_DATABASE_URL (for example postgresql://postgres:test@127.0.0.1:55432/postgres)
to run them; every test works in a schema of its own, dropped afterwards. With
CHT_PURGE_REQUIRE_POSTGRESQL set, as in CI, a missing database fails instead of skipping.
"""

import os
import secrets
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from cht_purge.adapters.local_files import LocalCandidateFiles
from cht_purge.application.ports import Clock
from cht_purge.application.use_cases.import_candidates import ImportCandidates, ImportRequest
from cht_purge.domain.candidate_files import FileImport

DATABASE_URL_ENV = "CHT_PURGE_TEST_DATABASE_URL"
REQUIRED_ENV = "CHT_PURGE_REQUIRE_POSTGRESQL"

try:
    import psycopg
    from psycopg import sql

    from cht_purge.adapters.postgresql import Database, PostgresCandidateLoader, migrate
    from cht_purge.adapters.postgresql.demo import load_demo

    HAVE_PSYCOPG = True
except ImportError:  # pragma: no cover - the postgresql extra is not installed
    HAVE_PSYCOPG = False


def load_csv(database: Any, list_name: str, path: Path, clock: Clock) -> FileImport:
    """Import one local CSV file with the default columns id, form and partition."""
    loader = PostgresCandidateLoader(database, clock)
    summary = ImportCandidates(LocalCandidateFiles(), loader).execute(
        ImportRequest(list_name, str(path))
    )
    (imported,) = summary.files
    return imported


def _unavailable(reason: str) -> None:
    if os.environ.get(REQUIRED_ENV):
        pytest.fail(f"{REQUIRED_ENV} is set but {reason}")
    pytest.skip(f"PostgreSQL tests skipped: {reason}")


@pytest.fixture
def database_url() -> str:
    if not HAVE_PSYCOPG:
        _unavailable("psycopg is not installed (pip install -e '.[dev]')")
    url = os.environ.get(DATABASE_URL_ENV, "")
    if not url:
        _unavailable(f"set {DATABASE_URL_ENV} to a disposable database")
    return url


@pytest.fixture
def schema(database_url: str) -> Iterator[str]:
    name = f"test_{uuid.uuid4().hex[:12]}"
    yield name
    with psycopg.connect(database_url, autocommit=True) as connection:
        connection.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(name)))


@pytest.fixture
def database(database_url: str, schema: str) -> Iterator[Any]:
    with Database(database_url, schema, attempts=3, delay_seconds=0.05) as opened:
        opened.run(lambda connection: migrate(connection, schema))
        yield opened


@pytest.fixture
def connection(database: Any) -> Any:
    return database.connection


SCALE_BATCHES = 150_000
SCALE_CANDIDATES_PER_PARTITION = 5_000_000
SCALE_PASSES = 200
SCALE_VERIFICATION_BATCHES = 120_000
SCALE_SQL = """
INSERT INTO candidate_list (name) VALUES ('big');
INSERT INTO target (list, name, database, document_id_template)
    VALUES ('big', 'document', 'medic', '{candidate_id}');
INSERT INTO partition_size
    SELECT 'big', y::text, %(per_partition)s FROM generate_series(2016, 2021) y;
INSERT INTO outcome_count
    SELECT 'big', 'document', y::text, s, %(per_partition)s / 10
    FROM generate_series(2016, 2021) y, unnest(ARRAY['purged', 'absent', 'skipped']) s;
INSERT INTO run (list, target, run_id, mode, started_at, finished_at, source_fingerprint,
                 stop_reason, alert, batches, outlook_window, outlook_opens_at, outlook_closes_at)
    SELECT 'big', 'document', 'r' || lpad(r::text, 6, '0'), 'execute',
           start, start + interval '50 minutes', 'postgresql:big', 'window_closed', false, 100,
           'nights', start, start + interval '50 minutes'
    FROM generate_series(1, %(runs)s) r,
         LATERAL (SELECT now() - (%(runs)s - r + 1) * interval '1 hour' AS start) s;
ANALYZE run;
ALTER TABLE batch DISABLE TRIGGER USER;
INSERT INTO batch (list, target, run_id, batch_number, mode, partition, started_at, finished_at,
                   requested, purged, discarded, consumed, purge_status, purge_latency_ms,
                   fetch_seconds, doc_count_after, record, purged_total, consumed_total)
    SELECT 'big', 'document', 'r' || lpad(((b - 1) / 100 + 1)::text, 6, '0'), b, 'execute',
           '2019', at, at + interval '20 seconds', 100, 90, 10, 100, 'completed', 300, 2.0,
           30000000 - b * 90, '{"database_after": {"doc_del_count": 5}}', 90 * b, 100 * b
    FROM generate_series(1, %(batches)s) b,
         LATERAL (SELECT now() - (%(runs)s - (b - 1) / 100) * interval '1 hour'
                         + ((b - 1) %% 100) * interval '30 seconds' AS at) t
    ORDER BY b;
ALTER TABLE batch ENABLE TRIGGER USER;
ANALYZE batch;
UPDATE run SET purged = 9000;
INSERT INTO run_compaction (list, target, run_id, kind, shard, design_document, first_seen,
                            last_seen, phase, progress, changes_done, total_changes)
    SELECT 'big', 'document', run_id, 'index', 'shards/e0000000-ffffffff/medic.1700000000',
           '_design/medic-client', started_at, finished_at, 'ids', 40, 400, 1000
    FROM run WHERE list = 'big';
INSERT INTO run_size (list, target, run_id, moment, subject, position, taken_at, file_bytes,
                      active_bytes)
    SELECT 'big', 'document', run_id, m.moment, o.subject, o.position,
           CASE m.moment WHEN 'start' THEN started_at ELSE finished_at END,
           100000000000, 60000000000
    FROM run, (VALUES ('start'), ('end')) m (moment),
         (VALUES ('database:medic', 1), ('view:medic', 2), ('nouveau:medic/search', 3))
             o (subject, position)
    WHERE list = 'big';
UPDATE target SET purged_total = 90 * %(batches)s, consumed_total = 100 * %(batches)s;
INSERT INTO batch_index_catch_up
    SELECT list, target, run_id, batch_number, i, 3 + batch_number %% 7, true
    FROM batch, unnest(ARRAY['view:medic', 'view:medic-client', 'nouveau:medic/contacts']) i;
INSERT INTO health_snapshot
    SELECT list, target, run_id, batch_number, finished_at, 180, 0, 4, 3, 0, 0, '{}'
    FROM batch;
INSERT INTO verification_pass (list, target, pass_id, scope_key, started_at, finished_at,
                               batches, checked, reappeared, repaired, cursor_partition,
                               cursor_position)
    SELECT 'big', 'document', 'p' || lpad(p::text, 4, '0'), 'partitions=*;sample=all',
           now() - (%(passes)s - p + 1) * interval '6 hours',
           now() - (%(passes)s - p + 1) * interval '6 hours' + interval '5 hours',
           %(verification_batches)s / %(passes)s,
           500 * (%(verification_batches)s / %(passes)s), 500, 250, '2021', 'z'
    FROM generate_series(1, %(passes)s) p;
INSERT INTO verification_run (list, target, run_id, pass_id, started_at, finished_at,
                              stop_reason, checked, reappeared)
    SELECT list, target, 'v' || pass_id, pass_id, started_at, finished_at,
           'candidates_exhausted', checked, reappeared
    FROM verification_pass WHERE list = 'big';
INSERT INTO verification_count
    SELECT 'big', 'document', 'p' || lpad(p::text, 4, '0'), y::text, 1000, 80
    FROM generate_series(1, %(passes)s) p, generate_series(2016, 2021) y;
INSERT INTO verification_batch (list, target, pass_id, batch_number, run_id, partition,
                                started_at, finished_at, checked, reappeared, check_seconds,
                                check_method, cursor_partition, cursor_position,
                                median_latency_ms, sentinel_backlog)
    SELECT 'big', 'document', pass_id, n, 'v' || pass_id, '2019',
           started_at + n * interval '10 seconds', started_at + n * interval '10 seconds'
               + interval '1 second', 500, 2, 0.6, 'bulk', '2019', lpad(n::text, 8, '0'), 150, 3
    FROM verification_pass, generate_series(1, %(verification_batches)s / %(passes)s) n
    WHERE list = 'big';
INSERT INTO verification_finding (list, target, pass_id, candidate_id, partition, document_id,
                                  revision, deleted, found_at, run_id)
    SELECT 'big', 'document', pass_id, 'c' || n, '2019', 'c' || n, '3-x', false,
           started_at + n * interval '1 second', 'v' || pass_id
    FROM verification_pass, generate_series(1, 500) n WHERE list = 'big';
ANALYZE;
"""


def _session_database(url: str, name: str) -> Iterator[Any]:
    try:
        with Database(url, name) as opened:
            opened.run(lambda connection: migrate(connection, name))
            yield opened
    finally:
        with psycopg.connect(url, autocommit=True) as connection:
            connection.execute(
                sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(name))
            )


@pytest.fixture(scope="session")
def session_database_url() -> str:
    if not HAVE_PSYCOPG:
        _unavailable("psycopg is not installed (pip install -e '.[dev]')")
    url = os.environ.get(DATABASE_URL_ENV, "")
    if not url:
        _unavailable(f"set {DATABASE_URL_ENV} to a disposable database")
    return url


@pytest.fixture(scope="session")
def demo_database(session_database_url: str) -> Iterator[Any]:
    """Generated purge history ending now, shared by the reporting tests."""
    for opened in _session_database(session_database_url, f"demo_{uuid.uuid4().hex[:12]}"):
        load_demo(
            opened,
            datetime.now(UTC),
            days=8,
            partitions={"2016": 30_000, "2017": 30_000, "2018": 30_000},
        )
        yield opened


@pytest.fixture(scope="session")
def scale_database(session_database_url: str) -> Iterator[Any]:
    """Counters for 30 million candidates and hundreds of thousands of batch rows."""
    for opened in _session_database(session_database_url, f"scale_{uuid.uuid4().hex[:12]}"):
        parameters = {
            "per_partition": SCALE_CANDIDATES_PER_PARTITION,
            "batches": SCALE_BATCHES,
            "runs": SCALE_BATCHES // 100,
            "passes": SCALE_PASSES,
            "verification_batches": SCALE_VERIFICATION_BATCHES,
        }
        with opened.connection.transaction():
            for statement in SCALE_SQL.split(";\n"):
                if statement.strip():
                    opened.connection.execute(statement.encode(), parameters)
        yield opened


@pytest.fixture
def role(database_url: str) -> Iterator[tuple[str, str]]:
    """A login role created for the test, with a random password, dropped afterwards."""
    name = f"reader_{uuid.uuid4().hex[:10]}"
    password = secrets.token_urlsafe(18)
    with psycopg.connect(database_url, autocommit=True) as admin:
        admin.execute(
            sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(
                sql.Identifier(name), sql.Literal(password)
            )
        )
    yield name, password
    with psycopg.connect(database_url, autocommit=True) as admin:
        admin.execute(sql.SQL("DROP OWNED BY {}").format(sql.Identifier(name)))
        admin.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(name)))
