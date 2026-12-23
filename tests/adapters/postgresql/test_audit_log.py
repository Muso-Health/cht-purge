import dataclasses
from pathlib import Path
from typing import Any

import pytest

from cht_purge.adapters.memory import FakeClock
from cht_purge.adapters.postgresql import (
    Database,
    PostgresAuditLog,
    PostgresCandidateSource,
)
from cht_purge.application.ports import AuditLogBusyError
from cht_purge.domain.audit import RunRecord
from cht_purge.domain.identifiers import DocumentIdTemplate
from cht_purge.domain.pace import PaceOverride
from cht_purge.domain.run import RunMode
from cht_purge.domain.schedule import WindowSpan
from cht_purge.domain.stop import Stop, StopReason
from cht_purge.domain.targets import Target
from tests.adapters.test_jsonl_audit import (
    COMPACTIONS,
    PACES,
    RUN_TIMING,
    SPACE_END,
    SPACE_START,
    T0,
    full_record,
)
from tests.postgresql import load_csv

LIST = "old-reports"
DOCUMENT = Target("document", "medic", DocumentIdTemplate("{candidate_id}"))
RUN_ID = "20260301T090000000000Z"


@pytest.fixture
def audit(database: Database, tmp_path: Path) -> PostgresAuditLog:
    path = tmp_path / "candidates.csv"
    path.write_text("id,partition\na,2019\n", encoding="utf-8")
    load_csv(database, LIST, path, FakeClock(T0))
    PostgresCandidateSource(database, LIST).register(DOCUMENT)
    return PostgresAuditLog(database, LIST, DOCUMENT.name)


def started(run_id: str = RUN_ID, mode: RunMode = RunMode.EXECUTE) -> RunRecord:
    return RunRecord(run_id, "document", mode, 1, T0, "sha256:abc")


def test_empty(audit: PostgresAuditLog) -> None:
    assert audit.last_batch_number() == 0
    assert audit.recorded_fingerprint() is None
    assert audit.latest_run_batches(100) == ()
    assert audit.recent_alerts(5) == ()
    assert audit.last_run() is None


def test_runs_round_trip(audit: PostgresAuditLog) -> None:
    run = started()
    audit.start_run(run)
    assert audit.last_run() == run
    finished = dataclasses.replace(
        run,
        finished_at=T0.replace(minute=9),
        stop=Stop(StopReason.NODE_MISSING, "n2"),
        batches=0,
        retries=2,
        purged=0,
        timing=RUN_TIMING,
    )
    audit.finish_run(finished)
    assert audit.last_run() == finished
    (alert,) = audit.recent_alerts(5)
    assert (alert.run_id, alert.stop, alert.at) == (RUN_ID, finished.stop, finished.finished_at)


def test_batches_round_trip_and_answer_queries(audit: PostgresAuditLog) -> None:
    audit.start_run(started())
    first, second = full_record(1), dataclasses.replace(full_record(2), stop=None)
    audit.append(first)
    audit.append(second)
    assert audit.latest_run_batches(100) == (first, second)
    assert audit.last_batch_number() == 2
    assert audit.recorded_fingerprint() == "sha256:abc"


def test_dry_runs_never_count_as_progress(audit: PostgresAuditLog) -> None:
    audit.start_run(started(mode=RunMode.DRY_RUN))
    audit.append(dataclasses.replace(full_record(1), mode=RunMode.DRY_RUN))
    assert audit.last_batch_number() == 0
    assert audit.latest_run_batches(100) == ()


def test_batch_details_are_queryable(audit: PostgresAuditLog, database: Database) -> None:
    audit.start_run(started())
    audit.append(full_record(1))
    batch = database.connection.execute(
        "SELECT requested, purged, discarded, purge_status, purge_latency_ms, fetch_seconds,"
        " update_seq_before, purge_seq_after, stop_reason, alert, window_name, retries,"
        " duration_seconds, catch_up_seconds, health_seconds, state_seconds, other_seconds"
        " FROM batch"
    ).fetchone()
    assert batch == (
        3,
        2,
        1,
        "completed",
        35.5,
        1.25,
        "100-abc",
        "6-def",
        "max_batches_reached",
        False,
        "weekday nights",
        1,
        60.0,
        10.5,
        0.8,
        0.3,
        47.11,
    )
    catch_up = database.connection.execute(
        "SELECT index_label, seconds, caught_up FROM batch_index_catch_up ORDER BY index_label"
    ).fetchall()
    assert catch_up == [("nouveau:medic/contacts", None, False), ("view:medic", 10.0, True)]
    health = database.connection.execute(
        "SELECT median_latency_ms, sentinel_backlog, nodes_expected, nodes_missing"
        " FROM health_snapshot"
    ).fetchone()
    assert health == (42.0, 3, 1, 0)


def test_alerts_view_lists_alert_stops(audit: PostgresAuditLog, database: Database) -> None:
    audit.start_run(started())
    audit.append(dataclasses.replace(full_record(1), stop=Stop(StopReason.PURGE_FAILED, "500")))
    rows = database.connection.execute("SELECT batch_number, stop_reason FROM alert").fetchall()
    assert rows == [(1, "purge_failed")]


def test_one_run_at_a_time_per_target(
    audit: PostgresAuditLog, database_url: str, schema: str
) -> None:
    with Database(database_url, schema) as other_connection:
        other = PostgresAuditLog(other_connection, LIST, DOCUMENT.name)
        with (
            audit.exclusive(),
            pytest.raises(AuditLogBusyError, match="document"),
            other.exclusive(),
        ):
            pass
        with other.exclusive():
            pass


def test_other_targets_are_not_blocked(
    audit: PostgresAuditLog, database_url: str, schema: str
) -> None:
    with Database(database_url, schema) as other_connection:
        other = PostgresAuditLog(other_connection, LIST, "info")
        with audit.exclusive(), other.exclusive():
            pass


@pytest.mark.parametrize(
    ("stop", "end"),
    [
        (Stop(StopReason.CANDIDATES_EXHAUSTED, ""), "finished"),
        (Stop(StopReason.WINDOW_CLOSED, ""), "stopped"),
        (Stop(StopReason.NODE_MISSING, "couchdb@b"), "alarm"),
    ],
)
def test_the_run_table_shows_how_each_run_ended(
    audit: PostgresAuditLog, database: Database, stop: Stop, end: str
) -> None:
    run = started()
    audit.start_run(run)
    assert database.connection.execute("SELECT run_end FROM run").fetchone() == (None,)
    audit.finish_run(dataclasses.replace(run, finished_at=run.started_at, stop=stop))
    assert database.connection.execute("SELECT run_end FROM run").fetchone() == (end,)


def test_the_window_outlook_is_kept_at_start_and_finish(audit: PostgresAuditLog) -> None:
    opening = WindowSpan("night", T0, T0.replace(hour=23))
    run = dataclasses.replace(started(), window_outlook=opening)
    audit.start_run(run)
    assert audit.last_run() == run
    later = WindowSpan("night", T0.replace(hour=22), T0.replace(hour=23))
    finished = dataclasses.replace(
        run,
        finished_at=T0.replace(hour=12),
        stop=Stop(StopReason.WINDOW_CLOSED, ""),
        window_outlook=later,
    )
    audit.finish_run(finished)
    assert audit.last_run() == finished


def test_run_times_are_queryable(audit: PostgresAuditLog, database: Database) -> None:
    run = started()
    audit.start_run(run)
    audit.finish_run(
        dataclasses.replace(
            run,
            finished_at=T0.replace(minute=5),
            stop=Stop(StopReason.MAX_BATCHES_REACHED, "1 batch(es) done"),
            batches=12,
            purged=1200,
            timing=RUN_TIMING,
        )
    )
    (row,) = database.connection.execute(
        "SELECT wall_seconds, catch_up_seconds, pause_seconds, other_seconds,"
        " documents_per_hour, batches_per_hour FROM report_runs"
    ).fetchall()
    assert row == (300.0, 95.0, 40.0, 145.0, 14400.0, 144.0)


class _Counting:
    """A connection that counts the statements sent through it."""

    def __init__(self, inner: Any, counter: list[str]) -> None:
        self._inner = inner
        self._counter = counter

    def execute(self, query: Any, *args: Any, **kwargs: Any) -> Any:
        self._counter.append(str(query)[:40])
        return self._inner.execute(query, *args, **kwargs)

    def transaction(self) -> Any:
        self._counter.extend(["BEGIN", "COMMIT"])
        return self._inner.transaction()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


def test_a_batch_is_recorded_in_one_round_trip(
    audit: PostgresAuditLog, database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    audit.start_run(started())
    sent: list[str] = []
    run = database.run
    monkeypatch.setattr(database, "run", lambda work: run(lambda c: work(_Counting(c, sent))))
    audit.append(full_record(1))
    assert len(sent) == 1
    monkeypatch.undo()
    assert audit.latest_run_batches(10) == (full_record(1),)
    counts = database.connection.execute(
        "SELECT (SELECT count(*) FROM batch_index_catch_up), (SELECT count(*) FROM health_snapshot)"
    ).fetchone()
    assert counts == (2, 1)


def test_recording_a_batch_twice_keeps_one_copy_of_everything(audit: PostgresAuditLog) -> None:
    audit.start_run(started())
    audit.append(full_record(1))
    audit.append(full_record(1))
    assert audit.latest_run_batches(10) == (full_record(1),)


def test_a_batch_without_health_or_catch_up(audit: PostgresAuditLog, database: Database) -> None:
    audit.start_run(started())
    record = dataclasses.replace(full_record(1), health=None, catch_up=())
    audit.append(record)
    assert audit.latest_run_batches(10) == (record,)
    counts = database.connection.execute(
        "SELECT (SELECT count(*) FROM batch_index_catch_up), (SELECT count(*) FROM health_snapshot)"
    ).fetchone()
    assert counts == (0, 0)


def test_compactions_seen_are_kept_with_the_run(
    audit: PostgresAuditLog, database: Database
) -> None:
    run = started()
    audit.start_run(run)
    finished = dataclasses.replace(
        run, finished_at=T0.replace(minute=9), stop=None, compactions=COMPACTIONS
    )
    audit.finish_run(finished)
    assert audit.last_run() == finished
    later = dataclasses.replace(
        COMPACTIONS[0], last_seen=T0.replace(minute=8), changes_done=400_000, progress=2
    )
    audit.finish_run(dataclasses.replace(finished, compactions=(later, COMPACTIONS[1])))
    last = audit.last_run()
    assert last is not None
    assert last.compactions == (later, COMPACTIONS[1])
    reported = database.connection.execute(
        "SELECT kind, design_document, seconds_seen, changes_done FROM report_compactions"
        " ORDER BY first_seen"
    ).fetchall()
    assert reported == [
        ("index", "_design/medic-client", 480.0, 400_000),
        ("database", None, 0.0, None),
    ]


def test_a_compaction_ignored_as_stalled_keeps_how_long_it_had_not_moved(
    audit: PostgresAuditLog, database: Database
) -> None:
    run = started()
    audit.start_run(run)
    finished = dataclasses.replace(
        run, finished_at=T0.replace(minute=9), stop=None, compactions=COMPACTIONS
    )
    audit.finish_run(finished)
    stalled = dataclasses.replace(COMPACTIONS[0], stalled_seconds=9000.0)
    audit.finish_run(dataclasses.replace(finished, compactions=(stalled, COMPACTIONS[1])))
    last = audit.last_run()
    assert last is not None
    assert last.compactions == (stalled, COMPACTIONS[1])
    reported = database.connection.execute(
        "SELECT kind, stalled_seconds FROM report_compactions ORDER BY first_seen"
    ).fetchall()
    assert reported == [("index", 9000.0), ("database", None)]


def test_a_run_without_compactions(audit: PostgresAuditLog) -> None:
    run = started()
    audit.start_run(run)
    audit.finish_run(dataclasses.replace(run, finished_at=T0.replace(minute=9)))
    last = audit.last_run()
    assert last is not None
    assert last.compactions == ()


def test_sizes_at_the_start_and_the_end_are_kept(
    audit: PostgresAuditLog, database: Database
) -> None:
    run = dataclasses.replace(started(), space_start=SPACE_START)
    audit.start_run(run)
    assert audit.last_run() == run
    finished = dataclasses.replace(run, finished_at=T0.replace(minute=9), space_end=SPACE_END)
    audit.finish_run(finished)
    audit.finish_run(finished)
    assert audit.last_run() == finished
    reclaimed = database.connection.execute(
        "SELECT subject, kind, file_bytes_reclaimed, active_bytes_reclaimed"
        " FROM report_space_reclaimed ORDER BY subject"
    ).fetchall()
    assert reclaimed == [
        ("database:medic", "database", 0, 1_000_000),
        ("nouveau:medic/contacts", "nouveau", 192, None),
        ("view:medic", "view", 0, 148),
    ]
    series = database.connection.execute(
        "SELECT moment, reclaimable_bytes FROM report_sizes WHERE kind = 'database' ORDER BY time"
    ).fetchall()
    assert series == [("start", 3_000_000), ("end", 4_000_000)]


def test_the_pace_of_a_run_and_of_its_batches_is_kept(
    audit: PostgresAuditLog, database: Database
) -> None:
    override = PaceOverride(batch_size=500, pause_seconds=0)
    run = dataclasses.replace(started(), pace_override=override)
    audit.start_run(run)
    audit.append(full_record(1))
    finished = dataclasses.replace(run, finished_at=T0.replace(minute=9), paces=PACES)
    audit.finish_run(finished)
    assert audit.last_run() == finished
    runs = database.connection.execute(
        "SELECT option_batch_size, option_pause_seconds, option_fetch_concurrency, paces"
        " FROM report_runs"
    ).fetchall()
    assert runs == [
        (
            500,
            0.0,
            None,
            [
                {"batch_size": 500, "pause_seconds": 0.0, "fetch_concurrency": 8},
                {"batch_size": 500, "pause_seconds": 0.0, "fetch_concurrency": 16},
            ],
        )
    ]
    batches = database.connection.execute(
        "SELECT batch_size, pause_seconds, fetch_concurrency FROM report_batch_timing"
    ).fetchall()
    assert batches == [(500, 0.0, 8)]
