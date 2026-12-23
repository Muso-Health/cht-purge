"""Runs and batches of one target, kept in PostgreSQL tables that answer ordinary SQL."""

from __future__ import annotations

import dataclasses
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from typing import Any, LiteralString

from psycopg.types.json import Jsonb

from cht_purge.adapters.audit_codec import decode, encode, encode_pace
from cht_purge.application.ports import AuditLogBusyError
from cht_purge.domain.audit import BatchRecord, RunRecord
from cht_purge.domain.batch import BatchSize
from cht_purge.domain.compaction import CompactionSighting
from cht_purge.domain.health import CompactionKind
from cht_purge.domain.pace import Pace, PaceOverride
from cht_purge.domain.progress import Alert
from cht_purge.domain.run import RunMode
from cht_purge.domain.schedule import WindowSpan
from cht_purge.domain.space import SpaceReading, StoredSize
from cht_purge.domain.stop import Stop, StopReason, abandoned
from cht_purge.domain.timing import Phase, PhaseTimes, RunTiming

from .database import Database
from .errors import record_keeping

_RUN_COLUMNS = (
    "run_id, mode, max_batches, started_at, source_fingerprint,"
    " finished_at, stop_reason, stop_detail, batches,"
    " outlook_window, outlook_opens_at, outlook_closes_at, retries, purged, wall_seconds,"
    " fetch_seconds, purge_seconds, catch_up_seconds, pause_seconds, state_seconds,"
    " health_seconds, waiting_seconds, other_seconds,"
    " paces, option_batch_size, option_pause_seconds, option_fetch_concurrency"
)

_RUN_PHASES = (
    Phase.FETCH,
    Phase.PURGE,
    Phase.CATCH_UP,
    Phase.PAUSE,
    Phase.STATE,
    Phase.HEALTH,
    Phase.WAITING,
    Phase.OTHER,
)


def _timing(wall: float | None, phases: tuple[Any, ...]) -> RunTiming | None:
    if wall is None:
        return None
    return RunTiming(
        wall,
        PhaseTimes({p: s for p, s in zip(_RUN_PHASES, phases, strict=True) if s is not None}),
    )


def _timing_columns(timing: RunTiming | None) -> dict[str, Any]:
    columns: dict[str, Any] = {"wall_seconds": timing.wall_seconds if timing else None}
    for phase in _RUN_PHASES:
        columns[f"{phase.value}_seconds"] = timing.phases[phase] if timing else None
    return columns


def _stop(reason: str | None, detail: str | None) -> Stop | None:
    return None if reason is None else Stop(StopReason(reason), detail or "")


def _outlook(span: WindowSpan | None) -> dict[str, Any]:
    return {
        "window": span.name if span else None,
        "opens_at": span.opens_at if span else None,
        "closes_at": span.closes_at if span else None,
    }


_COMPACTIONS = (
    "INSERT INTO run_compaction (list, target, run_id, kind, shard, design_document,"
    " first_seen, last_seen, phase, progress, changes_done, total_changes, stalled_seconds)"
    " SELECT f.list, f.target, f.run_id, c.* FROM finished f, unnest("
    "%(c_kind)s::text[], %(c_shard)s::text[], %(c_ddoc)s::text[], %(c_first)s::timestamptz[],"
    " %(c_last)s::timestamptz[], %(c_phase)s::text[], %(c_progress)s::integer[],"
    " %(c_done)s::bigint[], %(c_total)s::bigint[], %(c_stalled)s::double precision[]) AS c"
    " ON CONFLICT (list, target, run_id, kind, shard, design_document) DO UPDATE SET"
    " first_seen = least(run_compaction.first_seen, excluded.first_seen),"
    " last_seen = excluded.last_seen, phase = excluded.phase, progress = excluded.progress,"
    " changes_done = excluded.changes_done, total_changes = excluded.total_changes,"
    " stalled_seconds = greatest(run_compaction.stalled_seconds, excluded.stalled_seconds)"
)


_SIZES = (
    "INSERT INTO run_size (list, target, run_id, moment, subject, position, taken_at,"
    " file_bytes, active_bytes)"
    " SELECT r.list, r.target, r.run_id, %(s_moment)s, s.subject, s.position, %(s_taken_at)s,"
    " s.file_bytes, s.active_bytes FROM run_row r, unnest("
    "%(s_subject)s::text[], %(s_file)s::bigint[], %(s_active)s::bigint[])"
    " WITH ORDINALITY AS s (subject, file_bytes, active_bytes, position)"
    " ON CONFLICT DO NOTHING"
)


def _size_columns(moment: str, reading: SpaceReading | None) -> dict[str, Any]:
    sizes = reading.sizes if reading else ()
    return {
        "s_moment": moment,
        "s_taken_at": reading.taken_at if reading else None,
        "s_subject": [s.subject for s in sizes],
        "s_file": [s.file_bytes for s in sizes],
        "s_active": [s.active_bytes for s in sizes],
    }


def _space(rows: list[tuple[Any, ...]], moment: str) -> SpaceReading | None:
    chosen = [row for row in rows if row[0] == moment]
    if not chosen:
        return None
    return SpaceReading(
        chosen[0][1],
        tuple(StoredSize(subject, file, active) for _, _, subject, file, active in chosen),
    )


def _option_columns(override: PaceOverride | None) -> dict[str, Any]:
    return {
        "option_batch_size": override.batch_size if override else None,
        "option_pause_seconds": override.pause_seconds if override else None,
        "option_fetch_concurrency": override.fetch_concurrency if override else None,
    }


def _override(options: tuple[Any, ...]) -> PaceOverride | None:
    return PaceOverride(*options) if any(v is not None for v in options) else None


def _pace(data: dict[str, Any]) -> Pace:
    return Pace(
        BatchSize(int(data["batch_size"])),
        float(data["pause_seconds"]),
        int(data["fetch_concurrency"]),
    )


def _compaction_columns(sightings: tuple[CompactionSighting, ...]) -> dict[str, list[Any]]:
    return {
        "c_kind": [s.kind.value for s in sightings],
        "c_shard": [s.shard for s in sightings],
        "c_ddoc": [s.design_document or "" for s in sightings],
        "c_first": [s.first_seen for s in sightings],
        "c_last": [s.last_seen for s in sightings],
        "c_phase": [s.phase for s in sightings],
        "c_progress": [s.progress for s in sightings],
        "c_done": [s.changes_done for s in sightings],
        "c_total": [s.total_changes for s in sightings],
        "c_stalled": [s.stalled_seconds for s in sightings],
    }


def _batch_phases(record: BatchRecord) -> dict[str, float | None]:
    phases = record.phases
    known = record.duration_seconds is not None
    return {
        f"{phase.value}_seconds": phases[phase] if known else None
        for phase in (Phase.PURGE, Phase.CATCH_UP, Phase.HEALTH, Phase.STATE, Phase.OTHER)
    }


_APPEND: LiteralString = """
    WITH added AS (
        INSERT INTO batch (list, target, run_id, batch_number, mode, partition, window_name,
            started_at, finished_at, requested, purged, discarded, consumed, purge_status,
            purge_http_status, purge_latency_ms, fetch_seconds, doc_count_before,
            doc_count_after, update_seq_before, update_seq_after, purge_seq_before,
            purge_seq_after, stop_reason, stop_detail, alert, retries, duration_seconds,
            purge_seconds, catch_up_seconds, health_seconds, state_seconds, other_seconds,
            record, pace_batch_size, pace_pause_seconds, pace_fetch_concurrency)
        VALUES (%(list)s, %(target)s, %(run_id)s, %(batch_number)s, %(mode)s, %(partition)s,
            %(window)s, %(started_at)s, %(finished_at)s, %(requested)s, %(purged)s,
            %(discarded)s, %(consumed)s, %(purge_status)s, %(http_status)s, %(latency)s,
            %(fetch_seconds)s, %(doc_before)s, %(doc_after)s, %(update_before)s,
            %(update_after)s, %(purge_before)s, %(purge_after)s, %(reason)s, %(detail)s,
            %(alert)s, %(retries)s, %(duration)s, %(purge_seconds)s, %(catch_up_seconds)s,
            %(health_seconds)s, %(state_seconds)s, %(other_seconds)s, %(record)s,
            %(pace_batch_size)s, %(pace_pause_seconds)s, %(pace_fetch_concurrency)s)
        ON CONFLICT DO NOTHING
        RETURNING list, target, run_id, batch_number
    ),
    catch_up AS (
        INSERT INTO batch_index_catch_up (list, target, run_id, batch_number, index_label,
            seconds, caught_up)
        SELECT a.list, a.target, a.run_id, a.batch_number, u.label, u.seconds, u.caught_up
        FROM added a,
             unnest(%(labels)s::text[], %(catch_up_seconds_each)s::double precision[],
                    %(caught_up_each)s::boolean[]) AS u(label, seconds, caught_up)
    )
    INSERT INTO health_snapshot (list, target, run_id, batch_number, taken_at,
        median_latency_ms, error_rate, sentinel_backlog, nodes_expected, nodes_missing,
        nodes_unreachable, snapshot)
    SELECT a.list, a.target, a.run_id, a.batch_number, %(taken_at)s, %(median)s,
        %(error_rate)s, %(backlog)s, %(expected)s, %(missing)s, %(unreachable)s, %(snapshot)s
    FROM added a WHERE %(has_health)s
"""


class PostgresAuditLog:
    def __init__(self, database: Database, list_name: str, target: str) -> None:
        self._database = database
        self._list = list_name
        self._target = target

    def _key(self) -> dict[str, Any]:
        return {"list": self._list, "target": self._target}

    def _run(self, row: tuple[Any, ...]) -> RunRecord:
        run_id, mode, max_batches, started, fingerprint, finished, reason, detail, batches = row[:9]
        window, opens_at, closes_at, retries, purged, wall = row[9:15]
        return RunRecord(
            run_id=run_id,
            target=self._target,
            mode=RunMode(mode),
            max_batches=max_batches,
            started_at=started,
            source_fingerprint=fingerprint,
            finished_at=finished,
            stop=_stop(reason, detail),
            batches=batches,
            window_outlook=WindowSpan(window, opens_at, closes_at) if window else None,
            retries=retries,
            purged=purged,
            timing=_timing(wall, tuple(row[15:23])),
            paces=tuple(_pace(p) for p in row[23]),
            pace_override=_override(row[24:27]),
        )

    @record_keeping
    def start_run(self, run: RunRecord) -> None:
        """The run and the sizes read at its start, in one statement."""
        self._execute(
            "WITH run_row AS (INSERT INTO run (list, target, run_id, mode, max_batches,"
            " started_at, source_fingerprint, outlook_window, outlook_opens_at,"
            " outlook_closes_at, option_batch_size, option_pause_seconds,"
            " option_fetch_concurrency)"
            " VALUES (%(list)s, %(target)s, %(run_id)s, %(mode)s,"
            " %(max_batches)s, %(started_at)s, %(fingerprint)s, %(window)s, %(opens_at)s,"
            " %(closes_at)s, %(option_batch_size)s, %(option_pause_seconds)s,"
            " %(option_fetch_concurrency)s) ON CONFLICT DO NOTHING RETURNING list, target, run_id) "
            + _SIZES,
            {
                **_size_columns("start", run.space_start),
                **_option_columns(run.pace_override),
                **self._key(),
                **_outlook(run.window_outlook),
                "run_id": run.run_id,
                "mode": run.mode.value,
                "max_batches": run.max_batches,
                "started_at": run.started_at,
                "fingerprint": run.source_fingerprint,
            },
        )

    @record_keeping
    def finish_run(self, run: RunRecord) -> None:
        """The run's end and the compactions it saw, in one statement."""
        self._execute(
            "WITH finished AS (UPDATE run SET finished_at = %(finished_at)s,"
            " stop_reason = %(reason)s,"
            " stop_detail = %(detail)s, alert = %(alert)s, batches = %(batches)s,"
            " outlook_window = %(window)s, outlook_opens_at = %(opens_at)s,"
            " outlook_closes_at = %(closes_at)s, retries = %(retries)s, purged = %(purged)s,"
            " wall_seconds = %(wall_seconds)s, fetch_seconds = %(fetch_seconds)s,"
            " purge_seconds = %(purge_seconds)s, catch_up_seconds = %(catch_up_seconds)s,"
            " pause_seconds = %(pause_seconds)s, state_seconds = %(state_seconds)s,"
            " health_seconds = %(health_seconds)s, waiting_seconds = %(waiting_seconds)s,"
            " other_seconds = %(other_seconds)s, paces = %(paces)s"
            " WHERE list = %(list)s AND target = %(target)s AND run_id = %(run_id)s"
            " RETURNING list, target, run_id),"
            " run_row AS (SELECT * FROM finished),"
            " sized AS (" + _SIZES + ") " + _COMPACTIONS,
            {
                **_size_columns("end", run.space_end),
                **self._key(),
                **_outlook(run.window_outlook),
                "run_id": run.run_id,
                "finished_at": run.finished_at,
                "reason": run.stop.reason.value if run.stop else None,
                "detail": run.stop.detail if run.stop else None,
                "alert": bool(run.stop and run.stop.reason.is_alert),
                "batches": run.batches,
                "retries": run.retries,
                "purged": run.purged,
                **_timing_columns(run.timing),
                **_compaction_columns(run.compactions),
                "paces": Jsonb([encode_pace(p) for p in run.paces]),
            },
        )

    @record_keeping
    def append(self, record: BatchRecord) -> None:
        """The batch, its catch-up times and its health snapshot, in one statement: one round
        trip, all or nothing, and nothing added when the batch was already recorded."""
        parameters = {**self._batch_parameters(record), **self._health_parameters(record)}
        self._database.run(lambda connection: connection.execute(_APPEND, parameters))

    def _batch_parameters(self, record: BatchRecord) -> dict[str, Any]:
        before, after, stop = record.database_before, record.database_after, record.stop
        return {
            **self._key(),
            "run_id": record.run_id,
            "batch_number": record.batch_number,
            "mode": record.mode.value,
            "partition": record.partition,
            "window": record.window,
            "started_at": record.started_at,
            "finished_at": record.finished_at,
            "requested": len(record.requested),
            "purged": len(record.purged),
            "discarded": len(record.discarded),
            "consumed": record.consumed,
            "purge_status": record.purge.status.value,
            "http_status": record.purge.http_status,
            "latency": record.purge.latency_ms,
            "fetch_seconds": record.fetch_seconds,
            "doc_before": before.doc_count if before else None,
            "doc_after": after.doc_count if after else None,
            "update_before": before.update_seq.raw if before else None,
            "update_after": after.update_seq.raw if after else None,
            "purge_before": before.purge_seq.raw if before else None,
            "purge_after": after.purge_seq.raw if after else None,
            "reason": stop.reason.value if stop else None,
            "detail": stop.detail if stop else None,
            "alert": bool(stop and stop.reason.is_alert),
            "retries": len(record.retries),
            "duration": record.duration_seconds,
            **_batch_phases(record),
            "record": Jsonb(encode(record)),
            "pace_batch_size": record.pace.batch_size.value if record.pace else None,
            "pace_pause_seconds": record.pace.pause_seconds if record.pace else None,
            "pace_fetch_concurrency": record.pace.fetch_concurrency if record.pace else None,
            "labels": [c.index.label for c in record.catch_up],
            "catch_up_seconds_each": [c.seconds for c in record.catch_up],
            "caught_up_each": [c.caught_up for c in record.catch_up],
        }

    @staticmethod
    def _health_parameters(record: BatchRecord) -> dict[str, Any]:
        health = record.health
        if health is None:
            return {
                "has_health": False,
                **dict.fromkeys(
                    ("taken_at", "median", "error_rate", "backlog", "expected", "missing"), None
                ),
                "unreachable": None,
                "snapshot": None,
            }
        cluster, application = health.cluster, health.application
        return {
            "has_health": True,
            "taken_at": health.taken_at,
            "median": application.median_latency_ms,
            "error_rate": application.error_rate,
            "backlog": application.sentinel_backlog,
            "expected": len(cluster.cluster_nodes),
            "missing": len(cluster.missing_nodes),
            "unreachable": sum(1 for node in cluster.nodes if not node.reachable),
            "snapshot": Jsonb(encode(record)["health"]),
        }

    @record_keeping
    def last_batch_number(self) -> int:
        row = self._one(
            "SELECT coalesce(max(batch_number), 0) FROM batch"
            " WHERE list = %(list)s AND target = %(target)s AND mode = 'execute'",
            self._key(),
        )
        return int(row[0]) if row else 0

    @record_keeping
    def recorded_fingerprint(self) -> str | None:
        row = self._one(
            "SELECT record->>'source_fingerprint' FROM batch"
            " WHERE list = %(list)s AND target = %(target)s AND mode = 'execute'"
            " ORDER BY batch_number DESC LIMIT 1",
            self._key(),
        )
        return str(row[0]) if row else None

    @record_keeping
    def latest_run_batches(self, limit: int) -> tuple[BatchRecord, ...]:
        rows = self._all(
            "SELECT record FROM (SELECT record, batch_number FROM batch"
            " WHERE list = %(list)s AND target = %(target)s"
            " AND run_id = (SELECT run_id FROM batch WHERE list = %(list)s"
            " AND target = %(target)s AND mode = 'execute'"
            " ORDER BY batch_number DESC LIMIT 1)"
            " ORDER BY batch_number DESC LIMIT %(limit)s) latest ORDER BY batch_number",
            {**self._key(), "limit": limit},
        )
        return tuple(decode(row[0]) for row in rows)

    @record_keeping
    def recent_alerts(self, limit: int) -> tuple[Alert, ...]:
        rows = self._all(
            "SELECT coalesce(finished_at, started_at), run_id, mode, stop_reason, stop_detail"
            " FROM run WHERE list = %(list)s AND target = %(target)s AND alert"
            " ORDER BY coalesce(finished_at, started_at) DESC LIMIT %(limit)s",
            {**self._key(), "limit": limit},
        )
        alerts = []
        for at, run_id, mode, reason, detail in rows:
            stop = _stop(reason, detail)
            assert stop is not None
            alerts.append(Alert(at, run_id, RunMode(mode), stop))
        return tuple(alerts)

    @record_keeping
    def last_run(self) -> RunRecord | None:
        row = self._one(
            f"SELECT {_RUN_COLUMNS} FROM run WHERE list = %(list)s AND target = %(target)s"
            " ORDER BY started_at DESC, run_id DESC LIMIT 1",
            self._key(),
        )
        if not row:
            return None
        run = self._run(row)
        compactions = self._all(
            "SELECT kind, shard, design_document, first_seen, last_seen, phase, progress,"
            " changes_done, total_changes, stalled_seconds FROM run_compaction"
            " WHERE list = %(list)s AND target = %(target)s AND run_id = %(run_id)s"
            " ORDER BY first_seen, kind DESC, shard, design_document",
            {**self._key(), "run_id": run.run_id},
        )
        sizes = self._all(
            "SELECT moment, taken_at, subject, file_bytes, active_bytes FROM run_size"
            " WHERE list = %(list)s AND target = %(target)s AND run_id = %(run_id)s"
            " ORDER BY moment DESC, position",
            {**self._key(), "run_id": run.run_id},
        )
        return dataclasses.replace(
            run,
            space_start=_space(sizes, "start"),
            space_end=_space(sizes, "end"),
            compactions=tuple(
                CompactionSighting(CompactionKind(kind), shard, ddoc or None, first, last, *rest)
                for kind, shard, ddoc, first, last, *rest in compactions
            ),
        )

    @record_keeping
    def abandon_unfinished(self, at: datetime) -> tuple[str, ...]:
        stop = abandoned()
        rows = self._all(
            "UPDATE run SET finished_at = %(at)s, stop_reason = %(reason)s, alert = true,"
            " stop_detail = %(detail)s"
            " WHERE list = %(list)s AND target = %(target)s AND finished_at IS NULL"
            " RETURNING run_id",
            {**self._key(), "at": at, "reason": stop.reason.value, "detail": stop.detail},
        )
        return tuple(str(row[0]) for row in rows)

    def _execute(self, query: str, parameters: dict[str, Any]) -> None:
        self._database.run(lambda connection: connection.execute(query.encode(), parameters))

    def _one(self, query: str, parameters: dict[str, Any]) -> tuple[Any, ...] | None:
        return self._database.run(
            lambda connection: connection.execute(query.encode(), parameters).fetchone()
        )

    def _all(self, query: str, parameters: dict[str, Any]) -> list[tuple[Any, ...]]:
        return self._database.run(
            lambda connection: connection.execute(query.encode(), parameters).fetchall()
        )

    @contextmanager
    def exclusive(self) -> Iterator[None]:
        """A session lock: it is released when the process ends, however it ends."""
        lock = f"cht_purge:run:{self._list}:{self._target}"
        if not self._take(lock):
            raise AuditLogBusyError(
                f"another run holds target {self._target!r} of list {self._list!r}"
            )
        try:
            yield
        finally:
            self._release(lock)

    @record_keeping
    def _take(self, lock: str) -> bool:
        return self._database.try_lock(lock)

    @record_keeping
    def _release(self, lock: str) -> None:
        self._database.unlock(lock)
