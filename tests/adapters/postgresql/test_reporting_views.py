"""The reporting views: what they answer, on generated history, and their plans at scale."""

import dataclasses
import json
import time
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from cht_purge.adapters.memory import FakeClock
from cht_purge.adapters.postgresql import (
    Database,
    PostgresAuditLog,
    PostgresCandidateSource,
)
from cht_purge.adapters.postgresql.demo import LIST
from cht_purge.domain.audit import RunRecord
from cht_purge.domain.identifiers import DocumentIdTemplate
from cht_purge.domain.run import RunMode
from cht_purge.domain.schedule import WindowSpan
from cht_purge.domain.stop import Stop, StopReason
from cht_purge.domain.targets import Target
from tests.adapters.test_jsonl_audit import full_record
from tests.postgresql import load_csv

REPORTING_VIEWS = (
    "report_targets",
    "report_progress",
    "report_target_progress",
    "report_purge_timeline",
    "report_forecast",
    "report_batch_timing",
    "report_index_catch_up",
    "report_application_health",
    "report_database",
    "report_runs",
    "report_stops",
    "report_target_status",
    "report_verification_passes",
    "report_verification_partitions",
    "report_reappeared",
    "report_verification_checks",
    "report_verification_runs",
    "report_verification_status",
    "report_compactions",
    "report_sizes",
    "report_space_reclaimed",
)
LARGE_TABLES = {
    "candidate",
    "outcome",
    "batch",
    "batch_index_catch_up",
    "health_snapshot",
    "verification_batch",
    "verification_finding",
    "verification_count",
}
NEVER_READ = {"candidate", "outcome", "candidate_import"}


def rows(database: Database, query: str, *parameters: object) -> list[dict[str, Any]]:
    cursor = database.connection.execute(query.encode(), parameters or None)
    names = [column.name for column in cursor.description or ()]
    return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]


class TestOnGeneratedHistory:
    def test_every_reporting_view_exists(self, demo_database: Database) -> None:
        found = rows(
            demo_database,
            "SELECT table_name FROM information_schema.views"
            " WHERE table_schema = current_schema() AND table_name LIKE 'report%%'",
        )
        assert sorted(r["table_name"] for r in found) == sorted(REPORTING_VIEWS)

    def test_progress_adds_up(self, demo_database: Database) -> None:
        (target,) = rows(
            demo_database,
            "SELECT * FROM report_target_progress WHERE list = %s AND target = 'document'",
            LIST,
        )
        assert target["total"] == 90_000
        assert target["purged"] + target["absent"] + target["skipped"] == target["done"]
        assert target["done"] + target["pending"] == target["total"]
        assert 0 < target["percent_done"] < 100
        partitions = rows(
            demo_database,
            "SELECT * FROM report_progress WHERE list = %s AND target = 'document'"
            " ORDER BY partition",
            LIST,
        )
        assert [p["partition"] for p in partitions] == ["2016", "2017", "2018"]
        assert sum(p["done"] for p in partitions) == target["done"]

    def test_the_timeline_runs_up_to_the_purged_count(self, demo_database: Database) -> None:
        timeline = rows(
            demo_database,
            "SELECT * FROM report_purge_timeline WHERE list = %s AND target = 'document'"
            " ORDER BY batch_number",
            LIST,
        )
        running = 0
        for point in timeline:
            running += point["purged"]
            assert point["purged_total"] == running
        (target,) = rows(
            demo_database,
            "SELECT purged FROM report_target_progress WHERE list = %s AND target = 'document'",
            LIST,
        )
        assert running == target["purged"]

    def test_forecast_gives_rates_and_a_completion_date(self, demo_database: Database) -> None:
        (forecast,) = rows(
            demo_database,
            "SELECT * FROM report_forecast WHERE list = %s AND target = 'document'",
            LIST,
        )
        assert forecast["candidates_per_hour"] > 0
        assert forecast["purged_total"] > 0
        assert forecast["estimated_completion"] > datetime.now(UTC)

    def test_batch_time_is_split_into_its_parts(self, demo_database: Database) -> None:
        timing = rows(
            demo_database,
            "SELECT * FROM report_batch_timing WHERE list = %s AND mode = 'execute'",
            LIST,
        )
        assert timing
        for batch in timing:
            parts = (
                batch["fetch_seconds"]
                + float(batch["purge_seconds"])
                + batch["catch_up_seconds"]
                + batch["health_seconds"]
                + batch["state_seconds"]
                + float(batch["other_seconds"])
            )
            assert parts == pytest.approx(float(batch["total_seconds"]), abs=0.01)

    def test_the_slowest_index_stands_out(self, demo_database: Database) -> None:
        averages = rows(
            demo_database,
            "SELECT index_label, avg(seconds) AS seconds FROM report_index_catch_up"
            " WHERE list = %s AND target = 'document' AND mode = 'execute'"
            " GROUP BY index_label ORDER BY seconds DESC",
            LIST,
        )
        assert averages[0]["index_label"] == "view:medic-client"
        assert len(averages) == 3

    def test_application_health_and_database_counts(self, demo_database: Database) -> None:
        health = rows(
            demo_database,
            "SELECT max(median_latency_ms) AS worst, max(sentinel_backlog) AS backlog"
            " FROM report_application_health WHERE list = %s",
            LIST,
        )[0]
        assert health["worst"] > 1500
        assert health["backlog"] >= 300
        counts = rows(
            demo_database,
            "SELECT doc_count, doc_del_count FROM report_database"
            " WHERE list = %s AND target = 'document' AND mode = 'execute' ORDER BY time",
            LIST,
        )
        assert counts[0]["doc_count"] > counts[-1]["doc_count"]
        assert counts[0]["doc_del_count"] == 310_000

    def test_runs_and_stops_say_how_each_run_ended(self, demo_database: Database) -> None:
        runs = rows(
            demo_database,
            "SELECT * FROM report_runs WHERE list = %s AND target = 'document' ORDER BY started_at",
            LIST,
        )
        assert runs[0]["mode"] == "dry_run"
        ends = {(r["run_end"], r["stop_reason"]) for r in runs}
        assert ("alarm", "application_slow") in ends
        assert ("alarm", "abandoned") in ends
        assert ("stopped", "window_closed") in ends
        purged = rows(
            demo_database,
            "SELECT sum(purged) AS purged FROM report_runs WHERE list = %s AND target = 'document'",
            LIST,
        )[0]["purged"]
        (progress,) = rows(
            demo_database,
            "SELECT purged FROM report_target_progress WHERE list = %s AND target = 'document'",
            LIST,
        )
        assert purged == progress["purged"]
        for run in runs:
            if run["wall_seconds"] is None:
                continue
            parts = (
                sum(
                    run[f"{phase}_seconds"]
                    for phase in ("fetch", "purge", "catch_up", "pause", "state", "health")
                )
                + run["waiting_seconds"]
                + run["other_seconds"]
            )
            assert parts == pytest.approx(run["wall_seconds"])
        alerts = rows(
            demo_database, "SELECT stop_reason FROM report_stops WHERE alert AND list = %s", LIST
        )
        assert sorted(a["stop_reason"] for a in alerts) == ["abandoned", "application_slow"]

    def test_compactions_seen_during_runs(self, demo_database: Database) -> None:
        seen = rows(
            demo_database,
            "SELECT * FROM report_compactions WHERE list = %s ORDER BY first_seen",
            LIST,
        )
        assert {c["kind"] for c in seen} == {"index", "database"}
        assert {c["database"] for c in seen} == {"medic"}
        for compaction in seen:
            assert compaction["seconds_seen"] >= 0
            assert (compaction["design_document"] is None) == (compaction["kind"] == "database")
        runs = {r["run_id"] for r in rows(demo_database, "SELECT run_id FROM report_runs")}
        assert {c["run_id"] for c in seen} <= runs

    def test_sizes_are_charted_and_space_reclaimed_per_run(self, demo_database: Database) -> None:
        sizes = rows(
            demo_database,
            "SELECT * FROM report_sizes WHERE list = %s AND target = 'document'"
            " AND kind = 'database' ORDER BY time",
            LIST,
        )
        assert sizes
        assert {s["moment"] for s in sizes} == {"start", "end"}
        assert sizes[-1]["active_bytes"] < sizes[0]["active_bytes"]
        reclaimed = rows(
            demo_database,
            "SELECT * FROM report_space_reclaimed WHERE list = %s AND target = 'document'",
            LIST,
        )
        assert {r["kind"] for r in reclaimed} == {"database", "view", "nouveau"}
        database = [r for r in reclaimed if r["kind"] == "database"]
        assert all(r["active_bytes_reclaimed"] > 0 for r in database)
        assert any(r["file_bytes_reclaimed"] > 0 for r in database)

    def test_targets_are_listed_with_their_prerequisite(self, demo_database: Database) -> None:
        targets = rows(
            demo_database,
            "SELECT target, requires FROM report_targets WHERE list = %s ORDER BY target",
            LIST,
        )
        assert targets == [
            {"target": "document", "requires": None},
            {"target": "info", "requires": "document"},
        ]

    def test_verification_passes_add_up(self, demo_database: Database) -> None:
        passes = rows(
            demo_database,
            "SELECT * FROM report_verification_passes WHERE list = %s ORDER BY started_at",
            LIST,
        )
        assert [p["complete"] for p in passes] == [True, False]
        sample, partial = passes
        assert sample["sample_percent"] == 5
        assert sample["reappeared"] > 0
        assert sample["open_reappeared"] == 0
        assert sample["repaired"] + sample["left_alone"] == sample["reappeared"]
        assert partial["partitions"] == ["2016"]
        for verification in passes:
            (counted,) = rows(
                demo_database,
                "SELECT sum(checked) AS checked, sum(reappeared) AS reappeared"
                " FROM report_verification_partitions WHERE list = %s AND pass_id = %s",
                LIST,
                verification["pass_id"],
            )
            assert counted == {
                "checked": verification["checked"],
                "reappeared": verification["reappeared"],
            }
            (found,) = rows(
                demo_database,
                "SELECT count(*) AS n FROM report_reappeared WHERE list = %s AND pass_id = %s",
                LIST,
                verification["pass_id"],
            )
            assert found["n"] == verification["reappeared"]
        (status,) = rows(
            demo_database,
            "SELECT * FROM report_verification_status WHERE list = %s AND target = 'document'",
            LIST,
        )
        assert status["last_pass_id"] == partial["pass_id"]
        assert status["last_run_end"] == "stopped"


DOCUMENT = Target("document", "medic", DocumentIdTemplate("{candidate_id}"))


@pytest.fixture
def status(database: Database, tmp_path: Any) -> PostgresAuditLog:
    path = tmp_path / "c.csv"
    path.write_text("id,partition\na,2019\n", encoding="utf-8")
    load_csv(database, "l", path, FakeClock(datetime.now(UTC)))
    PostgresCandidateSource(database, "l").register(DOCUMENT)
    return PostgresAuditLog(database, "l", "document")


def run_record(started: datetime, outlook: WindowSpan | None, **changes: Any) -> RunRecord:
    run = RunRecord(
        f"r{started:%H%M%S%f}",
        "document",
        RunMode.EXECUTE,
        None,
        started,
        "postgresql:l",
        window_outlook=outlook,
    )
    return dataclasses.replace(run, **changes)


def target_status(database: Database) -> dict[str, Any]:
    (found,) = rows(database, "SELECT * FROM report_target_status WHERE list = 'l'")
    return found


class TestTargetStatus:
    def test_a_target_that_never_ran_expects_nothing(
        self, database: Database, status: PostgresAuditLog
    ) -> None:
        found = target_status(database)
        assert found["last_run_end"] is None
        assert found["expecting_progress"] is False
        assert found["minutes_without_progress"] == 0

    def test_an_open_window_without_a_run_counts_from_its_opening(
        self, database: Database, status: PostgresAuditLog
    ) -> None:
        now = datetime.now(UTC)
        yesterday = now - timedelta(days=1)
        status.start_run(run_record(yesterday, None))
        outlook = WindowSpan("nights", now - timedelta(minutes=90), now + timedelta(hours=3))
        status.finish_run(
            run_record(
                yesterday,
                outlook,
                finished_at=yesterday + timedelta(hours=1),
                stop=Stop(StopReason.WINDOW_CLOSED, ""),
            )
        )
        found = target_status(database)
        assert found["window_open_now"] is True
        assert found["run_open"] is False
        assert found["expecting_progress"] is True
        assert float(found["minutes_without_progress"]) == pytest.approx(90, abs=2)

    def test_a_closed_window_expects_nothing(
        self, database: Database, status: PostgresAuditLog
    ) -> None:
        now = datetime.now(UTC)
        outlook = WindowSpan("nights", now + timedelta(hours=5), now + timedelta(hours=9))
        status.start_run(run_record(now - timedelta(hours=2), None))
        status.finish_run(
            run_record(
                now - timedelta(hours=2),
                outlook,
                finished_at=now - timedelta(hours=1),
                stop=Stop(StopReason.WINDOW_CLOSED, ""),
            )
        )
        found = target_status(database)
        assert found["expecting_progress"] is False
        assert found["last_run_end"] == "stopped"
        assert found["last_run_alarm"] == 0

    def test_an_open_run_counts_from_its_last_batch(
        self, database: Database, status: PostgresAuditLog
    ) -> None:
        now = datetime.now(UTC)
        run = run_record(now - timedelta(hours=1), None)
        status.start_run(run)
        batch = dataclasses.replace(
            full_record(1),
            run_id=run.run_id,
            started_at=now - timedelta(minutes=21),
            finished_at=now - timedelta(minutes=20),
        )
        status.append(batch)
        found = target_status(database)
        assert found["run_open"] is True
        assert found["last_run_end"] == "running"
        assert float(found["minutes_without_progress"]) == pytest.approx(20, abs=2)

    def test_an_alarm_is_flagged_until_the_next_run(
        self, database: Database, status: PostgresAuditLog
    ) -> None:
        now = datetime.now(UTC)
        status.start_run(run_record(now - timedelta(hours=1), None))
        status.finish_run(
            run_record(
                now - timedelta(hours=1),
                None,
                finished_at=now,
                stop=Stop(StopReason.NODE_MISSING, "couchdb@node2"),
            )
        )
        assert target_status(database)["last_run_alarm"] == 1

    def test_a_dry_run_expects_no_progress(
        self, database: Database, status: PostgresAuditLog
    ) -> None:
        now = datetime.now(UTC)
        status.start_run(run_record(now - timedelta(hours=1), None, mode=RunMode.DRY_RUN))
        assert target_status(database)["expecting_progress"] is False


SCALE_QUERIES = {
    "report_targets": "SELECT * FROM report_targets WHERE list = 'big'",
    "report_progress": "SELECT * FROM report_progress WHERE list = 'big' AND target = 'document'",
    "report_target_progress": (
        "SELECT * FROM report_target_progress WHERE list = 'big' AND target = 'document'"
    ),
    "report_forecast": "SELECT * FROM report_forecast WHERE list = 'big' AND target = 'document'",
    "report_target_status": "SELECT * FROM report_target_status WHERE list = 'big'",
    **{
        view: (
            f"SELECT * FROM {view} WHERE list = 'big' AND target = 'document'"
            " AND time BETWEEN now() - interval '2 days' AND now()"
        )
        for view in (
            "report_purge_timeline",
            "report_batch_timing",
            "report_index_catch_up",
            "report_application_health",
            "report_database",
            "report_stops",
            "report_sizes",
            "report_space_reclaimed",
        )
    },
    "report_runs": (
        "SELECT * FROM report_runs WHERE list = 'big' AND target = 'document'"
        " AND started_at BETWEEN now() - interval '2 days' AND now()"
    ),
    "report_verification_passes": (
        "SELECT * FROM report_verification_passes WHERE list = 'big' AND target = 'document'"
        " AND started_at BETWEEN now() - interval '7 days' AND now()"
    ),
    "report_verification_partitions": (
        "SELECT * FROM report_verification_partitions WHERE list = 'big' AND target = 'document'"
        " AND pass_id = (SELECT last_pass_id FROM report_verification_status"
        " WHERE list = 'big' AND target = 'document')"
    ),
    "report_verification_runs": (
        "SELECT * FROM report_verification_runs WHERE list = 'big' AND target = 'document'"
        " AND started_at BETWEEN now() - interval '7 days' AND now()"
    ),
    "report_verification_status": "SELECT * FROM report_verification_status WHERE list = 'big'",
    "report_compactions": (
        "SELECT * FROM report_compactions WHERE list = 'big' AND target = 'document'"
        " AND first_seen BETWEEN now() - interval '2 days' AND now()"
    ),
    **{
        view: (
            f"SELECT * FROM {view} WHERE list = 'big' AND target = 'document'"
            " AND time BETWEEN now() - interval '2 days' AND now()"
        )
        for view in ("report_reappeared", "report_verification_checks")
    },
}


def plan_nodes(plan: dict[str, Any]) -> list[dict[str, Any]]:
    nodes = [plan]
    for child in plan.get("Plans", []):
        nodes.extend(plan_nodes(child))
    return nodes


def assert_no_scan_of_large_tables(database: Database, query: str) -> None:
    explained = database.connection.execute(("EXPLAIN (FORMAT JSON) " + query).encode()).fetchone()
    assert explained is not None
    document = explained[0] if isinstance(explained[0], list) else json.loads(explained[0])
    nodes = plan_nodes(document[0]["Plan"])
    for node in nodes:
        relation = node.get("Relation Name")
        assert relation not in NEVER_READ, f"{relation} read by: {query}"
        if relation in LARGE_TABLES:
            assert node["Node Type"] != "Seq Scan", f"full scan of {relation} by: {query}"
    started = time.perf_counter()
    database.connection.execute(query.encode()).fetchall()
    elapsed = time.perf_counter() - started
    assert elapsed < 1.0, f"{elapsed:.2f} s for: {query}"


class TestAtScale:
    def test_every_view_is_covered(self) -> None:
        assert sorted(SCALE_QUERIES) == sorted(REPORTING_VIEWS)

    @pytest.mark.parametrize("view", sorted(SCALE_QUERIES))
    def test_no_view_scans_a_large_table(self, scale_database: Database, view: str) -> None:
        assert_no_scan_of_large_tables(scale_database, SCALE_QUERIES[view])

    def test_the_scale_data_is_large(self, scale_database: Database) -> None:
        (count,) = scale_database.connection.execute(
            "SELECT count(*) FROM batch_index_catch_up"
        ).fetchone() or (0,)
        assert count >= 400_000
        (total,) = scale_database.connection.execute(
            "SELECT total FROM report_target_progress WHERE list = 'big'"
        ).fetchone() or (0,)
        assert total == 30_000_000
