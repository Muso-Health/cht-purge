"""JSON representation of audit records (schema version 2; version 1 batch lines are read too).

Derived values (median latency, error rate, alert flag, run end) are written for readers and
ignored on read.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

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
from cht_purge.domain.indexes import DatabaseInfo, ForcedUpdateResult, IndexKind, WatchedIndex
from cht_purge.domain.pace import Pace, PaceOverride
from cht_purge.domain.retry import Retry
from cht_purge.domain.run import RunMode
from cht_purge.domain.schedule import WindowSpan
from cht_purge.domain.space import SpaceReading, StoredSize
from cht_purge.domain.stop import Stop, StopReason, run_end
from cht_purge.domain.timing import Phase, PhaseTimes, RunTiming

SCHEMA_VERSION = 2
READABLE_VERSIONS = {1, 2}


def encode(record: BatchRecord) -> dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
        "record_type": "batch",
        "run_id": record.run_id,
        "mode": record.mode.value,
        "partition": record.partition,
        "batch_number": record.batch_number,
        "offset": record.offset,
        "consumed": record.consumed,
        "started_at": record.started_at.isoformat(),
        "finished_at": record.finished_at.isoformat(),
        "source_fingerprint": record.source_fingerprint,
        "requested": list(record.requested),
        "purged": list(record.purged),
        "discarded": [
            {
                "candidate_id": d.candidate_id,
                "document_id": d.document_id,
                "kind": d.kind.value,
                "detail": d.detail,
            }
            for d in record.discarded
        ],
        "purge": {
            "status": record.purge.status.value,
            "http_status": record.purge.http_status,
            "latency_ms": record.purge.latency_ms,
            "detail": record.purge.detail,
        },
        "database_before": _encode_database(record.database_before),
        "database_after": _encode_database(record.database_after),
        "catch_up": [
            {
                "index": c.index.label,
                "kind": c.index.kind.value,
                "design_doc": c.index.design_doc,
                "name": c.index.name,
                "caught_up": c.caught_up,
                "seconds": c.seconds,
                "pending_changes": c.pending_changes,
                "purge_seq_behind": c.purge_seq_behind,
                "initial_pending_changes": c.initial_pending_changes,
                "initial_purge_seq_behind": c.initial_purge_seq_behind,
                "forced_attempts": c.forced_attempts,
                "forced_seconds": c.forced_seconds,
                "forced_result": c.forced_result.value if c.forced_result else None,
                "forced_detail": c.forced_detail,
            }
            for c in record.catch_up
        ],
        "health": _encode_health(record.health),
        "stop": _encode_stop(record.stop),
        "window": record.window,
        "fetch_seconds": record.fetch_seconds,
        "retries": [
            {
                "operation": r.operation,
                "attempt": r.attempt,
                "reason": r.reason,
                "wait_seconds": r.wait_seconds,
            }
            for r in record.retries
        ],
        "duration_seconds": record.duration_seconds,
        "phases": encode_phases(record.phases),
        "pace": encode_pace(record.pace),
    }


def _encode_stop(stop: Stop | None) -> dict[str, Any] | None:
    if stop is None:
        return None
    return {"reason": stop.reason.value, "detail": stop.detail, "alert": stop.reason.is_alert}


def _decode_stop(data: dict[str, Any] | None) -> Stop | None:
    return None if data is None else Stop(StopReason(data["reason"]), data["detail"])


def encode_run(run: RunRecord) -> dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
        "record_type": "run",
        "run_id": run.run_id,
        "target": run.target,
        "mode": run.mode.value,
        "max_batches": run.max_batches,
        "started_at": run.started_at.isoformat(),
        "source_fingerprint": run.source_fingerprint,
        "finished_at": run.finished_at.isoformat() if run.finished_at else None,
        "stop": _encode_stop(run.stop),
        "end": run_end(run.stop).value if run.finished_at else None,
        "batches": run.batches,
        "window_outlook": _encode_outlook(run.window_outlook),
        "retries": run.retries,
        "purged": run.purged,
        "timing": _encode_timing(run.timing),
        "compactions": [encode_compaction(c) for c in run.compactions],
        "space_start": encode_space(run.space_start),
        "space_end": encode_space(run.space_end),
        "paces": [encode_pace(p) for p in run.paces],
        "pace_override": _encode_override(run.pace_override),
    }


def encode_pace(pace: Pace | None) -> dict[str, Any] | None:
    if pace is None:
        return None
    return {
        "batch_size": pace.batch_size.value,
        "pause_seconds": pace.pause_seconds,
        "fetch_concurrency": pace.fetch_concurrency,
    }


def _decode_pace(data: dict[str, Any] | None) -> Pace | None:
    if data is None:
        return None
    return Pace(
        BatchSize(int(data["batch_size"])),
        float(data["pause_seconds"]),
        int(data["fetch_concurrency"]),
    )


def _encode_override(override: PaceOverride | None) -> dict[str, Any] | None:
    if override is None:
        return None
    return {
        "batch_size": override.batch_size,
        "pause_seconds": override.pause_seconds,
        "fetch_concurrency": override.fetch_concurrency,
    }


def _decode_override(data: dict[str, Any] | None) -> PaceOverride | None:
    return None if data is None else PaceOverride(**data)


def encode_space(reading: SpaceReading | None) -> dict[str, Any] | None:
    if reading is None:
        return None
    return {
        "taken_at": reading.taken_at.isoformat(),
        "sizes": [
            {"subject": s.subject, "file_bytes": s.file_bytes, "active_bytes": s.active_bytes}
            for s in reading.sizes
        ],
    }


def _decode_space(data: dict[str, Any] | None) -> SpaceReading | None:
    if data is None:
        return None
    return SpaceReading(
        datetime.fromisoformat(data["taken_at"]),
        tuple(
            StoredSize(str(s["subject"]), s["file_bytes"], s["active_bytes"]) for s in data["sizes"]
        ),
    )


def encode_compaction(sighting: CompactionSighting) -> dict[str, Any]:
    return {
        "kind": sighting.kind.value,
        "shard": sighting.shard,
        "design_document": sighting.design_document,
        "first_seen": sighting.first_seen.isoformat(),
        "last_seen": sighting.last_seen.isoformat(),
        "phase": sighting.phase,
        "progress": sighting.progress,
        "changes_done": sighting.changes_done,
        "total_changes": sighting.total_changes,
        "stalled_seconds": sighting.stalled_seconds,
    }


def _decode_compaction(data: dict[str, Any]) -> CompactionSighting:
    return CompactionSighting(
        kind=CompactionKind(data["kind"]),
        shard=str(data["shard"]),
        design_document=data["design_document"],
        first_seen=datetime.fromisoformat(data["first_seen"]),
        last_seen=datetime.fromisoformat(data["last_seen"]),
        phase=data["phase"],
        progress=data["progress"],
        changes_done=data["changes_done"],
        total_changes=data["total_changes"],
        stalled_seconds=data.get("stalled_seconds"),
    )


def encode_phases(phases: PhaseTimes) -> dict[str, float]:
    return {phase.value: phases[phase] for phase in Phase if phase in phases.seconds}


def _decode_phases(data: dict[str, Any] | None) -> PhaseTimes:
    return PhaseTimes({Phase(key): float(value) for key, value in (data or {}).items()})


def _encode_timing(timing: RunTiming | None) -> dict[str, Any] | None:
    if timing is None:
        return None
    return {"wall_seconds": timing.wall_seconds, "phases": encode_phases(timing.phases)}


def _decode_timing(data: dict[str, Any] | None) -> RunTiming | None:
    if data is None:
        return None
    return RunTiming(float(data["wall_seconds"]), _decode_phases(data["phases"]))


def _encode_outlook(span: WindowSpan | None) -> dict[str, Any] | None:
    if span is None:
        return None
    return {
        "name": span.name,
        "opens_at": span.opens_at.isoformat(),
        "closes_at": span.closes_at.isoformat(),
    }


def _decode_outlook(data: dict[str, Any] | None) -> WindowSpan | None:
    if data is None:
        return None
    return WindowSpan(
        str(data["name"]),
        datetime.fromisoformat(data["opens_at"]),
        datetime.fromisoformat(data["closes_at"]),
    )


def decode_run(data: dict[str, Any]) -> RunRecord:
    _check_version(data)
    finished = data["finished_at"]
    return RunRecord(
        run_id=str(data["run_id"]),
        target=str(data["target"]),
        mode=RunMode(data["mode"]),
        max_batches=data["max_batches"],
        started_at=datetime.fromisoformat(data["started_at"]),
        source_fingerprint=str(data["source_fingerprint"]),
        finished_at=datetime.fromisoformat(finished) if finished else None,
        stop=_decode_stop(data["stop"]),
        batches=int(data["batches"]),
        window_outlook=_decode_outlook(data.get("window_outlook")),
        retries=int(data.get("retries", 0)),
        purged=int(data.get("purged", 0)),
        timing=_decode_timing(data.get("timing")),
        compactions=tuple(_decode_compaction(c) for c in data.get("compactions", ())),
        space_start=_decode_space(data.get("space_start")),
        space_end=_decode_space(data.get("space_end")),
        paces=tuple(p for p in map(_decode_pace, data.get("paces", ())) if p is not None),
        pace_override=_decode_override(data.get("pace_override")),
    )


def is_run(data: dict[str, Any]) -> bool:
    return data.get("record_type") == "run"


def _check_version(data: dict[str, Any]) -> None:
    version = data.get("schema_version")
    if version not in READABLE_VERSIONS:
        raise ValueError(f"unsupported schema_version {version!r}")


def _encode_database(info: DatabaseInfo | None) -> dict[str, Any] | None:
    if info is None:
        return None
    return {
        "doc_count": info.doc_count,
        "doc_del_count": info.doc_del_count,
        "update_seq": info.update_seq.raw,
        "purge_seq": info.purge_seq.raw,
        "file_bytes": info.file_bytes,
        "active_bytes": info.active_bytes,
    }


def _encode_health(snapshot: HealthSnapshot | None) -> dict[str, Any] | None:
    if snapshot is None:
        return None
    cluster, application = snapshot.cluster, snapshot.application
    return {
        "taken_at": snapshot.taken_at.isoformat(),
        "cluster": {
            "cluster_nodes": list(cluster.cluster_nodes),
            "all_nodes": list(cluster.all_nodes),
            "missing_nodes": list(cluster.missing_nodes),
            "nodes": [
                {
                    "name": n.name,
                    "reachable": n.reachable,
                    "run_queue": n.run_queue,
                    "process_count": n.process_count,
                    "memory_processes_bytes": n.memory_processes_bytes,
                }
                for n in cluster.nodes
            ],
            "active_tasks": [
                {
                    "type": t.type,
                    "database": t.database,
                    "design_document": t.design_document,
                    "index": t.index,
                    "phase": t.phase,
                    "progress": t.progress,
                    "changes_done": t.changes_done,
                    "total_changes": t.total_changes,
                    "node": t.node,
                    "detail": t.detail,
                }
                for t in cluster.active_tasks
            ],
        },
        "application": {
            "median_latency_ms": application.median_latency_ms,
            "error_rate": application.error_rate,
            "sentinel_backlog": application.sentinel_backlog,
            "version": application.version,
            "samples": [
                {"target": s.target, "latency_ms": s.latency_ms, "ok": s.ok, "detail": s.detail}
                for s in application.samples
            ],
        },
    }


def decode(data: dict[str, Any]) -> BatchRecord:
    _check_version(data)
    purge = data["purge"]
    return BatchRecord(
        run_id=str(data["run_id"]),
        mode=RunMode(data["mode"]),
        partition=str(data["partition"]),
        batch_number=int(data["batch_number"]),
        offset=None if data["offset"] is None else int(data["offset"]),
        consumed=int(data["consumed"]),
        started_at=datetime.fromisoformat(data["started_at"]),
        finished_at=datetime.fromisoformat(data["finished_at"]),
        source_fingerprint=str(data["source_fingerprint"]),
        requested=tuple(CandidateId(str(c)) for c in data["requested"]),
        purged=tuple(DocumentId(str(d)) for d in data["purged"]),
        discarded=tuple(
            Discarded(
                CandidateId(d["candidate_id"]),
                DocumentId(d["document_id"]),
                DiscardKind(d["kind"]),
                d["detail"],
            )
            for d in data["discarded"]
        ),
        purge=PurgeOutcome(
            PurgeStatus(purge["status"]), purge["http_status"], purge["latency_ms"], purge["detail"]
        ),
        database_before=_decode_database(data["database_before"]),
        database_after=_decode_database(data["database_after"]),
        catch_up=tuple(
            IndexCatchUp(
                WatchedIndex(IndexKind(c["kind"]), c["design_doc"], c["name"]),
                bool(c["caught_up"]),
                c["seconds"],
                int(c["pending_changes"]),
                int(c["purge_seq_behind"]),
                c.get("initial_pending_changes"),
                c.get("initial_purge_seq_behind"),
                int(c.get("forced_attempts", 0)),
                float(c.get("forced_seconds", 0.0)),
                ForcedUpdateResult(c["forced_result"]) if c.get("forced_result") else None,
                str(c.get("forced_detail", "")),
            )
            for c in data["catch_up"]
        ),
        health=_decode_health(data["health"]),
        stop=_decode_stop(data["stop"]),
        window=data.get("window"),
        fetch_seconds=data.get("fetch_seconds"),
        retries=tuple(
            Retry(str(r["operation"]), int(r["attempt"]), str(r["reason"]), r["wait_seconds"])
            for r in data.get("retries", ())
        ),
        duration_seconds=data.get("duration_seconds"),
        phases=_decode_phases(data.get("phases")),
        pace=_decode_pace(data.get("pace")),
    )


def _decode_database(data: dict[str, Any] | None) -> DatabaseInfo | None:
    if data is None:
        return None
    return DatabaseInfo(
        doc_count=int(data["doc_count"]),
        doc_del_count=int(data["doc_del_count"]),
        update_seq=SequenceNumber.parse(data["update_seq"]),
        purge_seq=SequenceNumber.parse(data["purge_seq"]),
        file_bytes=data.get("file_bytes"),
        active_bytes=data.get("active_bytes"),
    )


def _decode_tasks(cluster: dict[str, Any]) -> tuple[ActiveTask, ...]:
    """Records written before every task type was kept list ``indexer_tasks`` without a type."""
    tasks = cluster.get("active_tasks", cluster.get("indexer_tasks", ()))
    return tuple(
        ActiveTask(
            type=t.get("type", "unknown"),
            database=t.get("database"),
            design_document=t.get("design_document"),
            index=t.get("index"),
            phase=t.get("phase"),
            progress=t.get("progress"),
            changes_done=t.get("changes_done"),
            total_changes=t.get("total_changes"),
            node=t.get("node"),
            detail=t.get("detail"),
        )
        for t in tasks
    )


def _decode_health(data: dict[str, Any] | None) -> HealthSnapshot | None:
    if data is None:
        return None
    cluster, application = data["cluster"], data["application"]
    return HealthSnapshot(
        taken_at=datetime.fromisoformat(data["taken_at"]),
        cluster=ClusterHealth(
            cluster_nodes=tuple(cluster["cluster_nodes"]),
            all_nodes=tuple(cluster["all_nodes"]),
            nodes=tuple(
                NodeHealth(
                    n["name"],
                    n["reachable"],
                    n["run_queue"],
                    n["process_count"],
                    n["memory_processes_bytes"],
                )
                for n in cluster["nodes"]
            ),
            active_tasks=_decode_tasks(cluster),
        ),
        application=ApplicationHealth(
            samples=tuple(
                ProbeSample(s["target"], s["latency_ms"], s["ok"], s["detail"])
                for s in application["samples"]
            ),
            sentinel_backlog=application["sentinel_backlog"],
            version=application["version"],
        ),
    )
