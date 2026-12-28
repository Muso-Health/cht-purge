import dataclasses
import json
import stat
from datetime import UTC, datetime
from pathlib import Path

import pytest

from cht_purge.adapters.audit_codec import decode, encode
from cht_purge.adapters.jsonl_audit import AuditLogError, JsonlAuditLog
from cht_purge.application.ports import AuditLogBusyError
from cht_purge.domain.audit import BatchRecord, IndexCatchUp, PurgeOutcome, RunRecord
from cht_purge.domain.batch import BatchSize, Discarded, DiscardKind, PurgeStatus
from cht_purge.domain.compaction import CompactionSighting
from cht_purge.domain.health import (
    ActiveTask,
    ApplicationHealth,
    ClusterHealth,
    CompactionKind,
    HealthSnapshot,
    NodeHealth,
    ProbeSample,
)
from cht_purge.domain.identifiers import CandidateId, DocumentId, SequenceNumber
from cht_purge.domain.indexes import DatabaseInfo, ForcedUpdateResult, WatchedIndex
from cht_purge.domain.pace import Pace, PaceOverride
from cht_purge.domain.retry import Retry
from cht_purge.domain.run import RunMode
from cht_purge.domain.schedule import WindowSpan
from cht_purge.domain.space import SpaceReading, StoredSize
from cht_purge.domain.stop import Stop, StopReason
from cht_purge.domain.timing import Phase, PhaseTimes, RunTiming

T0 = datetime(2026, 3, 1, 9, 0, tzinfo=UTC)
RUN_TIMING = RunTiming.of(
    300.0, PhaseTimes({Phase.FETCH: 20.0, Phase.CATCH_UP: 95.0, Phase.PAUSE: 40.0})
)


COMPACTIONS = (
    CompactionSighting(
        CompactionKind.INDEX,
        "shards/e0000000-ffffffff/medic.1700000000",
        "_design/medic-client",
        T0,
        T0.replace(minute=5),
        phase="ids",
        progress=1,
        changes_done=347_604,
        total_changes=55_988_339,
        stalled_seconds=7200.0,
    ),
    CompactionSighting(
        CompactionKind.DATABASE,
        "shards/00000000-1fffffff/medic.1700000000",
        None,
        T0.replace(minute=2),
        T0.replace(minute=2),
    ),
)


SPACE_START = SpaceReading(
    T0,
    (
        StoredSize("database:medic", 9_000_000, 6_000_000),
        StoredSize("view:medic", 4096, 2048),
        StoredSize("nouveau:medic/contacts", 8192, None),
    ),
)
SPACE_END = SpaceReading(
    T0.replace(minute=9),
    (
        StoredSize("database:medic", 9_000_000, 5_000_000),
        StoredSize("view:medic", 4096, 1900),
        StoredSize("nouveau:medic/contacts", 8000, None),
    ),
)


PACES = (Pace(BatchSize(500), 0.0, 8), Pace(BatchSize(500), 0.0, 16))


def full_record(number: int = 1) -> BatchRecord:
    db_before = DatabaseInfo(10, 1, SequenceNumber.parse("100-abc"), SequenceNumber.parse("5-def"))
    db_after = DatabaseInfo(
        8, 1, SequenceNumber.parse("101-abc"), SequenceNumber.parse("6-def"), 9000, 6000
    )
    return BatchRecord(
        run_id="20260301T090000000000Z",
        mode=RunMode.EXECUTE,
        partition="2019",
        batch_number=number,
        offset=0,
        consumed=3,
        started_at=T0,
        finished_at=T0.replace(minute=1),
        source_fingerprint="sha256:abc",
        requested=(CandidateId("a"), CandidateId("b"), CandidateId("c")),
        purged=(DocumentId("a"), DocumentId("b")),
        discarded=(Discarded(CandidateId("c"), DocumentId("c"), DiscardKind.MISSING),),
        purge=PurgeOutcome(PurgeStatus.COMPLETED, 201, 35.5, ""),
        database_before=db_before,
        database_after=db_after,
        catch_up=(
            IndexCatchUp(WatchedIndex.view("medic"), True, 10.0, 0, 0),
            IndexCatchUp(
                WatchedIndex.nouveau("medic", "contacts"),
                False,
                None,
                4,
                1,
                9,
                100,
                2,
                21.5,
                ForcedUpdateResult.TIMED_OUT,
                "no answer",
            ),
        ),
        health=HealthSnapshot(
            taken_at=T0.replace(minute=1),
            cluster=ClusterHealth(
                cluster_nodes=("n1",),
                all_nodes=("n1",),
                nodes=(NodeHealth("n1", True, 2, 900, 123),),
                active_tasks=(
                    ActiveTask(
                        "indexer", "shards/x/medic.1", "_design/medic", None, None, 50, 5, 10
                    ),
                    ActiveTask(
                        "search_indexer",
                        "shards/x/medic.1",
                        "_design/medic",
                        index="contacts",
                        node="n1",
                    ),
                    ActiveTask("view_compaction", "shards/x/medic.1", "_design/m", phase="ids"),
                    ActiveTask("replication", None, detail="source a -> target b"),
                ),
            ),
            application=ApplicationHealth(
                samples=(ProbeSample("/api/info", 42.0, True, "HTTP 200"),),
                sentinel_backlog=3,
                version="5.3.3",
            ),
        ),
        stop=Stop(StopReason.MAX_BATCHES_REACHED, "1 batch(es) done"),
        window="weekday nights",
        fetch_seconds=1.25,
        retries=(Retry("GET /medic/a", 1, "HTTP 503 no server available", 0.5),),
        duration_seconds=60.0,
        phases=PhaseTimes(
            {
                Phase.FETCH: 1.25,
                Phase.PURGE: 0.04,
                Phase.CATCH_UP: 10.5,
                Phase.HEALTH: 0.8,
                Phase.STATE: 0.3,
                Phase.OTHER: 47.11,
            }
        ),
        pace=PACES[0],
    )


def test_absent_file_has_no_records(tmp_path: Path) -> None:
    assert JsonlAuditLog(tmp_path / "audit" / "run.jsonl").records() == ()


def test_round_trips_a_complete_record(tmp_path: Path) -> None:
    path = tmp_path / "audit" / "run.jsonl"
    record = full_record()
    JsonlAuditLog(path).append(record)
    assert JsonlAuditLog(path).records() == (record,)


def test_round_trips_a_minimal_record(tmp_path: Path) -> None:
    path = tmp_path / "run.jsonl"
    record = BatchRecord(
        run_id="r",
        mode=RunMode.DRY_RUN,
        partition="p",
        batch_number=1,
        offset=0,
        consumed=0,
        started_at=T0,
        finished_at=T0,
        source_fingerprint="f",
        requested=(),
        purged=(),
        discarded=(),
        purge=PurgeOutcome(PurgeStatus.NOT_ATTEMPTED, None, None, ""),
        database_before=None,
        database_after=None,
        catch_up=(),
        health=None,
        stop=None,
    )
    JsonlAuditLog(path).append(record)
    assert JsonlAuditLog(path).records() == (record,)


def test_one_readable_json_object_per_line(tmp_path: Path) -> None:
    path = tmp_path / "run.jsonl"
    log = JsonlAuditLog(path)
    log.append(full_record(1))
    log.append(full_record(2))
    lines = path.read_text().splitlines()
    assert len(lines) == 2
    first = json.loads(lines[0])
    assert first["schema_version"] == 2
    assert first["record_type"] == "batch"
    assert first["stop"] == {
        "reason": "max_batches_reached",
        "detail": "1 batch(es) done",
        "alert": False,
    }
    assert first["purge"]["latency_ms"] == 35.5
    assert first["database_before"]["purge_seq"] == "5-def"
    assert first["catch_up"][0]["index"] == "view:medic"
    assert first["health"]["application"]["median_latency_ms"] == 42.0


def test_file_is_private_to_its_owner(tmp_path: Path) -> None:
    path = tmp_path / "run.jsonl"
    JsonlAuditLog(path).append(full_record())
    assert stat.S_IMODE(path.stat().st_mode) == 0o600


def test_corrupt_line_is_reported_with_its_number(tmp_path: Path) -> None:
    path = tmp_path / "run.jsonl"
    JsonlAuditLog(path).append(full_record())
    with path.open("a") as handle:
        handle.write('{"schema_version": 1, "run_id"')
    with pytest.raises(AuditLogError, match="line 2"):
        JsonlAuditLog(path).records()


def test_unknown_schema_version_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "run.jsonl"
    path.write_text('{"schema_version": 99}\n')
    with pytest.raises(AuditLogError, match="schema_version"):
        JsonlAuditLog(path).records()


def test_exclusive_lock_refuses_a_second_holder(tmp_path: Path) -> None:
    path = tmp_path / "run.jsonl"
    first, second = JsonlAuditLog(path), JsonlAuditLog(path)
    with first.exclusive(), pytest.raises(AuditLogBusyError), second.exclusive():
        pass
    with second.exclusive():
        pass


def test_runs_are_recorded_and_the_latest_state_wins(tmp_path: Path) -> None:
    log = JsonlAuditLog(tmp_path / "run.jsonl")
    started = RunRecord("r1", "document", RunMode.EXECUTE, None, T0, "fp")
    log.start_run(started)
    assert log.last_run() == started
    alert = Stop(StopReason.NODE_MISSING, "node2")
    outlook = WindowSpan("night", T0.replace(minute=5), T0.replace(hour=23))
    finished = dataclasses.replace(
        started,
        finished_at=T0.replace(minute=5),
        stop=alert,
        batches=0,
        window_outlook=outlook,
        retries=3,
        purged=446,
        timing=RUN_TIMING,
        compactions=COMPACTIONS,
        space_start=SPACE_START,
        space_end=SPACE_END,
        paces=PACES,
        pace_override=PaceOverride(batch_size=500, pause_seconds=0),
    )
    log.finish_run(finished)
    assert JsonlAuditLog(log.path).runs() == (finished,)
    assert [a.stop for a in log.recent_alerts(5)] == [alert]


def test_queries_over_batches(tmp_path: Path) -> None:
    log = JsonlAuditLog(tmp_path / "run.jsonl")
    log.append(full_record(1))
    log.append(full_record(2))
    assert log.last_batch_number() == 2
    assert log.recorded_fingerprint() == "sha256:abc"
    assert [r.batch_number for r in log.latest_run_batches(100)] == [1, 2]


def test_reads_schema_version_1_batches_and_null_offsets(tmp_path: Path) -> None:
    path = tmp_path / "run.jsonl"
    JsonlAuditLog(path).append(dataclasses.replace(full_record(), offset=None))
    data = json.loads(path.read_text())
    data["schema_version"] = 1
    del data["record_type"]
    path.write_text(json.dumps(data) + "\n")
    (record,) = JsonlAuditLog(path).records()
    assert record.offset is None


def test_reads_indexer_tasks_of_earlier_records_as_tasks_of_unknown_type(tmp_path: Path) -> None:
    path = tmp_path / "run.jsonl"
    JsonlAuditLog(path).append(full_record())
    data = json.loads(path.read_text())
    cluster = data["health"]["cluster"]
    del cluster["active_tasks"]
    cluster["indexer_tasks"] = [
        {
            "database": "shards/x/medic.1",
            "design_document": "_design/medic-client",
            "progress": 0,
            "changes_done": 347604,
            "total_changes": 55988339,
        }
    ]
    path.write_text(json.dumps(data) + "\n")
    (record,) = JsonlAuditLog(path).records()
    assert record.health is not None
    (task,) = record.health.cluster.active_tasks
    assert (task.type, task.design_document, task.total_changes) == (
        "unknown",
        "_design/medic-client",
        55988339,
    )
    assert not task.builds_index


def test_reads_records_written_before_the_initial_lag_and_forced_updates_were_kept() -> None:
    line = encode(full_record())
    old = {"index", "kind", "design_doc", "name", "caught_up", "seconds"}
    old |= {"pending_changes", "purge_seq_behind"}
    line["catch_up"] = [{k: v for k, v in c.items() if k in old} for c in line["catch_up"]]
    second = decode(line).catch_up[1]
    assert (second.initial_pending_changes, second.initial_purge_seq_behind) == (None, None)
    assert (second.pending_changes, second.purge_seq_behind) == (4, 1)
    assert (second.forced_attempts, second.forced_seconds, second.forced_result) == (0, 0.0, None)
