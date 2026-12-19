"""JSON representation of audit records (schema version 1).

Derived values (median latency, error rate, alert flag) are written for readers and ignored on read.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from cht_purge.domain.audit import BatchRecord, IndexCatchUp, PurgeOutcome
from cht_purge.domain.batch import Discarded, DiscardKind, PurgeStatus
from cht_purge.domain.health import (
    ApplicationHealth,
    ClusterHealth,
    HealthSnapshot,
    IndexerTask,
    NodeHealth,
    ProbeSample,
)
from cht_purge.domain.identifiers import CandidateId, DocumentId, SequenceNumber
from cht_purge.domain.indexes import DatabaseInfo, IndexKind, WatchedIndex
from cht_purge.domain.run import RunMode
from cht_purge.domain.stop import Stop, StopReason

SCHEMA_VERSION = 1


def encode(record: BatchRecord) -> dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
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
            }
            for c in record.catch_up
        ],
        "health": _encode_health(record.health),
        "stop": None
        if record.stop is None
        else {
            "reason": record.stop.reason.value,
            "detail": record.stop.detail,
            "alert": record.stop.reason.is_alert,
        },
    }


def _encode_database(info: DatabaseInfo | None) -> dict[str, Any] | None:
    if info is None:
        return None
    return {
        "doc_count": info.doc_count,
        "doc_del_count": info.doc_del_count,
        "update_seq": info.update_seq.raw,
        "purge_seq": info.purge_seq.raw,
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
            "indexer_tasks": [
                {
                    "database": t.database,
                    "design_document": t.design_document,
                    "progress": t.progress,
                    "changes_done": t.changes_done,
                    "total_changes": t.total_changes,
                }
                for t in cluster.indexer_tasks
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
    version = data.get("schema_version")
    if version != SCHEMA_VERSION:
        raise ValueError(f"unsupported schema_version {version!r}")
    purge = data["purge"]
    stop = data["stop"]
    return BatchRecord(
        run_id=str(data["run_id"]),
        mode=RunMode(data["mode"]),
        partition=str(data["partition"]),
        batch_number=int(data["batch_number"]),
        offset=int(data["offset"]),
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
            )
            for c in data["catch_up"]
        ),
        health=_decode_health(data["health"]),
        stop=None if stop is None else Stop(StopReason(stop["reason"]), stop["detail"]),
    )


def _decode_database(data: dict[str, Any] | None) -> DatabaseInfo | None:
    if data is None:
        return None
    return DatabaseInfo(
        doc_count=int(data["doc_count"]),
        doc_del_count=int(data["doc_del_count"]),
        update_seq=SequenceNumber.parse(data["update_seq"]),
        purge_seq=SequenceNumber.parse(data["purge_seq"]),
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
            indexer_tasks=tuple(
                IndexerTask(
                    t["database"],
                    t["design_document"],
                    t["progress"],
                    t["changes_done"],
                    t["total_changes"],
                )
                for t in cluster["indexer_tasks"]
            ),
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
