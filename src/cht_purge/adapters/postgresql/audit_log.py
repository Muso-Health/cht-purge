"""Runs and batches of one target, kept in PostgreSQL tables that answer ordinary SQL."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from typing import Any

from psycopg.types.json import Jsonb

from cht_purge.adapters.audit_codec import decode, encode
from cht_purge.application.ports import AuditLogBusyError
from cht_purge.domain.audit import BatchRecord, RunRecord
from cht_purge.domain.progress import Alert
from cht_purge.domain.run import RunMode
from cht_purge.domain.schedule import WindowSpan
from cht_purge.domain.stop import Stop, StopReason, abandoned
from cht_purge.domain.timing import Phase, PhaseTimes, RunTiming

from .connection import Connection
from .database import Database
from .errors import record_keeping

_RUN_COLUMNS = (
    "run_id, mode, max_batches, started_at, source_fingerprint,"
    " finished_at, stop_reason, stop_detail, batches,"
    " outlook_window, outlook_opens_at, outlook_closes_at, retries, purged, wall_seconds,"
    " fetch_seconds, purge_seconds, catch_up_seconds, pause_seconds, state_seconds,"
    " health_seconds, waiting_seconds, other_seconds"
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


def _batch_phases(record: BatchRecord) -> dict[str, float | None]:
    phases = record.phases
    known = record.duration_seconds is not None
    return {
        f"{phase.value}_seconds": phases[phase] if known else None
        for phase in (Phase.PURGE, Phase.CATCH_UP, Phase.HEALTH, Phase.STATE, Phase.OTHER)
    }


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
            timing=_timing(wall, tuple(row[15:])),
        )

    @record_keeping
    def start_run(self, run: RunRecord) -> None:
        self._execute(
            "INSERT INTO run (list, target, run_id, mode, max_batches, started_at,"
            " source_fingerprint, outlook_window, outlook_opens_at, outlook_closes_at)"
            " VALUES (%(list)s, %(target)s, %(run_id)s, %(mode)s,"
            " %(max_batches)s, %(started_at)s, %(fingerprint)s, %(window)s, %(opens_at)s,"
            " %(closes_at)s) ON CONFLICT DO NOTHING",
            {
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
        self._execute(
            "UPDATE run SET finished_at = %(finished_at)s, stop_reason = %(reason)s,"
            " stop_detail = %(detail)s, alert = %(alert)s, batches = %(batches)s,"
            " outlook_window = %(window)s, outlook_opens_at = %(opens_at)s,"
            " outlook_closes_at = %(closes_at)s, retries = %(retries)s, purged = %(purged)s,"
            " wall_seconds = %(wall_seconds)s, fetch_seconds = %(fetch_seconds)s,"
            " purge_seconds = %(purge_seconds)s, catch_up_seconds = %(catch_up_seconds)s,"
            " pause_seconds = %(pause_seconds)s, state_seconds = %(state_seconds)s,"
            " health_seconds = %(health_seconds)s, waiting_seconds = %(waiting_seconds)s,"
            " other_seconds = %(other_seconds)s"
            " WHERE list = %(list)s AND target = %(target)s AND run_id = %(run_id)s",
            {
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
            },
        )

    @record_keeping
    def append(self, record: BatchRecord) -> None:
        self._database.run(lambda connection: self._append(connection, record))

    def _append(self, connection: Connection, record: BatchRecord) -> None:
        key = {**self._key(), "run_id": record.run_id, "batch_number": record.batch_number}
        before, after, stop = record.database_before, record.database_after, record.stop
        with connection.transaction():
            inserted = connection.execute(
                "INSERT INTO batch (list, target, run_id, batch_number, mode, partition,"
                " window_name, started_at, finished_at, requested, purged, discarded, consumed,"
                " purge_status, purge_http_status, purge_latency_ms, fetch_seconds,"
                " doc_count_before, doc_count_after, update_seq_before, update_seq_after,"
                " purge_seq_before, purge_seq_after, stop_reason, stop_detail, alert, retries,"
                " duration_seconds, purge_seconds, catch_up_seconds, health_seconds,"
                " state_seconds, other_seconds, record)"
                " VALUES ("
                " %(list)s, %(target)s, %(run_id)s, %(batch_number)s, %(mode)s, %(partition)s,"
                " %(window)s, %(started_at)s, %(finished_at)s, %(requested)s, %(purged)s,"
                " %(discarded)s, %(consumed)s, %(purge_status)s, %(http_status)s,"
                " %(latency)s, %(fetch_seconds)s, %(doc_before)s, %(doc_after)s, %(update_before)s,"
                " %(update_after)s, %(purge_before)s, %(purge_after)s, %(reason)s,"
                " %(detail)s, %(alert)s, %(retries)s, %(duration)s, %(purge_seconds)s,"
                " %(catch_up_seconds)s, %(health_seconds)s, %(state_seconds)s,"
                " %(other_seconds)s, %(record)s)"
                " ON CONFLICT DO NOTHING RETURNING 1",
                {
                    **key,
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
                },
            ).fetchone()
            if inserted is None:
                return
            for catch_up in record.catch_up:
                connection.execute(
                    "INSERT INTO batch_index_catch_up (list, target, run_id, batch_number,"
                    " index_label, seconds, caught_up) VALUES (%(list)s, %(target)s,"
                    " %(run_id)s, %(batch_number)s, %(label)s, %(seconds)s, %(caught_up)s)",
                    {
                        **key,
                        "label": catch_up.index.label,
                        "seconds": catch_up.seconds,
                        "caught_up": catch_up.caught_up,
                    },
                )
            if record.health is not None:
                self._insert_health(connection, key, record)

    def _insert_health(
        self, connection: Connection, key: dict[str, Any], record: BatchRecord
    ) -> None:
        health = record.health
        assert health is not None
        cluster, application = health.cluster, health.application
        connection.execute(
            "INSERT INTO health_snapshot (list, target, run_id, batch_number, taken_at,"
            " median_latency_ms, error_rate, sentinel_backlog, nodes_expected, nodes_missing,"
            " nodes_unreachable, snapshot) VALUES (%(list)s, %(target)s, %(run_id)s,"
            " %(batch_number)s, %(taken_at)s, %(latency)s, %(error_rate)s, %(backlog)s,"
            " %(expected)s, %(missing)s, %(unreachable)s, %(snapshot)s)",
            {
                **key,
                "taken_at": health.taken_at,
                "latency": application.median_latency_ms,
                "error_rate": application.error_rate,
                "backlog": application.sentinel_backlog,
                "expected": len(cluster.cluster_nodes),
                "missing": len(cluster.missing_nodes),
                "unreachable": sum(1 for node in cluster.nodes if not node.reachable),
                "snapshot": Jsonb(encode(record)["health"]),
            },
        )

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
        return self._run(row) if row else None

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
