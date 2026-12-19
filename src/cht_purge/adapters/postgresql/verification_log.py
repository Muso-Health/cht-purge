"""Verification passes, runs, batches and findings of one target, kept in PostgreSQL."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any, LiteralString

from cht_purge.domain.candidates import CandidateCursor
from cht_purge.domain.identifiers import CandidateId, DocumentId, Revision
from cht_purge.domain.stop import abandoned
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

from .connection import Connection
from .database import Database
from .errors import record_keeping

_PASS_COLUMNS: LiteralString = (
    "pass_id, partitions, purged_after, purged_before, sample_percent, sample_size,"
    " sampling_fraction, sampling_seed, sampling_limit, started_at, finished_at,"
    " cursor_partition, cursor_position, checked, reappeared, repaired, left_alone, check_method"
)


class PostgresVerificationLog:
    def __init__(self, database: Database, list_name: str, target: str) -> None:
        self._database = database
        self._list = list_name
        self._target = target

    def _key(self) -> dict[str, Any]:
        return {"list": self._list, "target": self._target}

    def _pass(self, row: tuple[Any, ...]) -> VerificationPass:
        (pass_id, partitions, after, before, percent, size, fraction, seed, limit, started,
         finished, cursor_partition, cursor_position, checked, reappeared, repaired,
         left_alone, method) = row  # fmt: skip
        sample = None if percent is None and size is None else SampleSpec(percent, size)
        return VerificationPass(
            pass_id=pass_id,
            target=self._target,
            scope=VerificationScope(tuple(partitions), after, before, sample),
            sampling=None if fraction is None else Sampling(fraction, seed, limit),
            started_at=started,
            cursor=(
                None
                if cursor_partition is None
                else CandidateCursor(cursor_partition, cursor_position)
            ),
            checked=checked,
            reappeared=reappeared,
            repaired=repaired,
            left_alone=left_alone,
            finished_at=finished,
            check_method=method,
        )

    @record_keeping
    def latest_pass(self, scope_key: str) -> VerificationPass | None:
        row = self._one(
            f"SELECT {_PASS_COLUMNS} FROM verification_pass"
            " WHERE list = %(list)s AND target = %(target)s AND scope_key = %(scope_key)s"
            " ORDER BY started_at DESC, pass_id DESC LIMIT 1",
            {**self._key(), "scope_key": scope_key},
        )
        return self._pass(row) if row else None

    @record_keeping
    def last_pass(self) -> VerificationPass | None:
        row = self._one(
            f"SELECT {_PASS_COLUMNS} FROM verification_pass"
            " WHERE list = %(list)s AND target = %(target)s"
            " ORDER BY started_at DESC, pass_id DESC LIMIT 1",
            self._key(),
        )
        return self._pass(row) if row else None

    @record_keeping
    def start_pass(self, verification: VerificationPass) -> None:
        scope, sampling = verification.scope, verification.sampling
        sample = scope.sample
        self._execute(
            "INSERT INTO verification_pass (list, target, pass_id, scope_key, partitions,"
            " purged_after, purged_before, sample_percent, sample_size, sampling_fraction,"
            " sampling_seed, sampling_limit, started_at) VALUES (%(list)s, %(target)s,"
            " %(pass_id)s, %(scope_key)s, %(partitions)s, %(after)s, %(before)s, %(percent)s,"
            " %(size)s, %(fraction)s, %(seed)s, %(limit)s, %(started_at)s)"
            " ON CONFLICT DO NOTHING",
            {
                **self._key(),
                "pass_id": verification.pass_id,
                "scope_key": scope.key,
                "partitions": list(scope.partitions),
                "after": scope.purged_after,
                "before": scope.purged_before,
                "percent": sample.percent if sample else None,
                "size": sample.size if sample else None,
                "fraction": sampling.fraction if sampling else None,
                "seed": sampling.seed if sampling else None,
                "limit": sampling.limit if sampling else None,
                "started_at": verification.started_at,
            },
        )

    @record_keeping
    def record_batch(self, verification: VerificationPass, batch: VerificationBatch) -> None:
        self._database.run(lambda connection: self._record_batch(connection, verification, batch))

    def _record_batch(
        self, connection: Connection, verification: VerificationPass, batch: VerificationBatch
    ) -> None:
        key = {**self._key(), "pass_id": verification.pass_id}
        with connection.transaction():
            stored = connection.execute(
                "SELECT cursor_partition, cursor_position, batches FROM verification_pass"
                " WHERE list = %(list)s AND target = %(target)s AND pass_id = %(pass_id)s"
                " FOR UPDATE",
                key,
            ).fetchone()
            assert stored is not None
            cursor = None if stored[0] is None else CandidateCursor(stored[0], stored[1])
            if cursor != batch.after:
                return
            number = int(stored[2]) + 1
            reappeared = batch.reappeared
            connection.execute(
                "UPDATE verification_pass SET cursor_partition = %(partition)s,"
                " cursor_position = %(position)s, batches = %(number)s,"
                " checked = checked + %(checked)s, reappeared = reappeared + %(reappeared)s,"
                " check_method = %(method)s"
                " WHERE list = %(list)s AND target = %(target)s AND pass_id = %(pass_id)s",
                {
                    **key,
                    "partition": batch.cursor.partition,
                    "position": batch.cursor.position,
                    "number": number,
                    "checked": len(batch.findings),
                    "reappeared": len(reappeared),
                    "method": batch.check_method,
                },
            )
            health, stop = batch.health, batch.stop
            connection.execute(
                "INSERT INTO verification_batch (list, target, pass_id, batch_number, run_id,"
                " partition, started_at, finished_at, checked, reappeared, check_seconds,"
                " check_method, cursor_partition, cursor_position, median_latency_ms,"
                " sentinel_backlog, stop_reason, stop_detail, alert) VALUES (%(list)s,"
                " %(target)s, %(pass_id)s, %(number)s, %(run_id)s, %(partition)s,"
                " %(started_at)s, %(finished_at)s, %(checked)s, %(reappeared)s, %(seconds)s,"
                " %(method)s, %(cursor_partition)s, %(cursor_position)s, %(latency)s,"
                " %(backlog)s, %(reason)s, %(detail)s, %(alert)s)",
                {
                    **key,
                    "number": number,
                    "run_id": batch.run_id,
                    "partition": batch.partition,
                    "started_at": batch.started_at,
                    "finished_at": batch.finished_at,
                    "checked": len(batch.findings),
                    "reappeared": len(reappeared),
                    "seconds": batch.check_seconds,
                    "method": batch.check_method,
                    "cursor_partition": batch.cursor.partition,
                    "cursor_position": batch.cursor.position,
                    "latency": health.application.median_latency_ms if health else None,
                    "backlog": health.application.sentinel_backlog if health else None,
                    "reason": stop.reason.value if stop else None,
                    "detail": stop.detail if stop else None,
                    "alert": bool(stop and stop.reason.is_alert),
                },
            )
            connection.execute(
                "INSERT INTO verification_count (list, target, pass_id, partition, checked,"
                " reappeared) SELECT %(list)s, %(target)s, %(pass_id)s, partition, count(*),"
                " count(*) FILTER (WHERE reappeared)"
                " FROM unnest(%(partitions)s::text[], %(flags)s::boolean[])"
                " AS f(partition, reappeared) GROUP BY partition"
                " ON CONFLICT (list, target, pass_id, partition) DO UPDATE SET"
                " checked = verification_count.checked + excluded.checked,"
                " reappeared = verification_count.reappeared + excluded.reappeared",
                {
                    **key,
                    "partitions": [f.partition for f in batch.findings],
                    "flags": [f.revision is not None for f in batch.findings],
                },
            )
            if reappeared:
                connection.execute(
                    "INSERT INTO verification_finding (list, target, pass_id, candidate_id,"
                    " partition, document_id, revision, deleted, found_at, run_id)"
                    " SELECT %(list)s, %(target)s, %(pass_id)s, f.* , %(run_id)s FROM"
                    " unnest(%(ids)s::text[], %(partitions)s::text[], %(documents)s::text[],"
                    " %(revisions)s::text[], %(deleted)s::boolean[], %(times)s::timestamptz[])"
                    " AS f ON CONFLICT DO NOTHING",
                    {
                        **key,
                        "run_id": batch.run_id,
                        "ids": [f.candidate_id for f in reappeared],
                        "partitions": [f.partition for f in reappeared],
                        "documents": [f.document_id for f in reappeared],
                        "revisions": [f.revision for f in reappeared],
                        "deleted": [f.deleted for f in reappeared],
                        "times": [f.checked_at for f in reappeared],
                    },
                )

    @record_keeping
    def record_repairs(self, verification: VerificationPass, repairs: Sequence[Repair]) -> None:
        if not repairs:
            return
        parameters = {
            **self._key(),
            "pass_id": verification.pass_id,
            "ids": [r.candidate_id for r in repairs],
            "statuses": [r.status.value for r in repairs],
            "details": [r.detail or None for r in repairs],
            "times": [r.at for r in repairs],
        }
        self._execute(
            "WITH closed AS (UPDATE verification_finding f SET repair = r.status,"
            " repair_detail = r.detail, repaired_at = r.at"
            " FROM unnest(%(ids)s::text[], %(statuses)s::text[], %(details)s::text[],"
            " %(times)s::timestamptz[]) AS r(candidate_id, status, detail, at)"
            " WHERE f.list = %(list)s AND f.target = %(target)s AND f.pass_id = %(pass_id)s"
            " AND f.candidate_id = r.candidate_id AND f.repair IS NULL RETURNING f.repair)"
            " UPDATE verification_pass SET"
            f" repaired = repaired + (SELECT count(*) FROM closed WHERE repair = "
            f"'{RepairStatus.REPAIRED.value}'),"
            f" left_alone = left_alone + (SELECT count(*) FROM closed WHERE repair = "
            f"'{RepairStatus.LEFT_ALONE.value}')"
            " WHERE list = %(list)s AND target = %(target)s AND pass_id = %(pass_id)s",
            parameters,
        )

    @record_keeping
    def open_findings(
        self, pass_id: str, after: CandidateCursor | None, limit: int
    ) -> tuple[Finding, ...]:
        rows = self._database.run(
            lambda connection: connection.execute(
                "SELECT candidate_id, partition, document_id, revision, deleted, found_at"
                " FROM verification_finding WHERE list = %(list)s AND target = %(target)s"
                " AND pass_id = %(pass_id)s AND repair IS NULL"
                " AND (partition, candidate_id) > (%(partition)s, %(position)s)"
                " ORDER BY partition, candidate_id LIMIT %(limit)s",
                {
                    **self._key(),
                    "pass_id": pass_id,
                    "partition": after.partition if after else "",
                    "position": after.position if after else "",
                    "limit": limit,
                },
            ).fetchall()
        )
        return tuple(
            Finding(
                CandidateId(candidate_id),
                partition,
                DocumentId(document_id),
                FindingStatus.REAPPEARED,
                Revision(revision),
                deleted,
                found_at,
            )
            for candidate_id, partition, document_id, revision, deleted, found_at in rows
        )

    @record_keeping
    def finish_pass(self, verification: VerificationPass) -> None:
        self._execute(
            "UPDATE verification_pass SET finished_at = %(finished_at)s"
            " WHERE list = %(list)s AND target = %(target)s AND pass_id = %(pass_id)s"
            " AND finished_at IS NULL",
            {
                **self._key(),
                "pass_id": verification.pass_id,
                "finished_at": verification.finished_at,
            },
        )

    @record_keeping
    def start_run(self, run: VerificationRun) -> None:
        self._execute(
            "INSERT INTO verification_run (list, target, run_id, pass_id, repair, started_at)"
            " VALUES (%(list)s, %(target)s, %(run_id)s, %(pass_id)s, %(repair)s, %(started_at)s)"
            " ON CONFLICT DO NOTHING",
            {
                **self._key(),
                "run_id": run.run_id,
                "pass_id": run.pass_id,
                "repair": run.repair.value if run.repair else None,
                "started_at": run.started_at,
            },
        )

    @record_keeping
    def finish_run(self, run: VerificationRun) -> None:
        self._execute(
            "UPDATE verification_run SET finished_at = %(finished_at)s,"
            " stop_reason = %(reason)s, stop_detail = %(detail)s, alert = %(alert)s,"
            " checked = %(checked)s, reappeared = %(reappeared)s, repaired = %(repaired)s"
            " WHERE list = %(list)s AND target = %(target)s AND run_id = %(run_id)s",
            {
                **self._key(),
                "run_id": run.run_id,
                "finished_at": run.finished_at,
                "reason": run.stop.reason.value if run.stop else None,
                "detail": run.stop.detail if run.stop else None,
                "alert": bool(run.stop and run.stop.reason.is_alert),
                "checked": run.checked,
                "reappeared": run.reappeared,
                "repaired": run.repaired,
            },
        )

    @record_keeping
    def abandon_unfinished(self, at: datetime) -> tuple[str, ...]:
        stop = abandoned()
        rows = self._database.run(
            lambda connection: connection.execute(
                "UPDATE verification_run SET finished_at = %(at)s, stop_reason = %(reason)s,"
                " stop_detail = %(detail)s, alert = true"
                " WHERE list = %(list)s AND target = %(target)s AND finished_at IS NULL"
                " RETURNING run_id",
                {**self._key(), "at": at, "reason": stop.reason.value, "detail": stop.detail},
            ).fetchall()
        )
        return tuple(str(row[0]) for row in rows)

    def _execute(self, query: str, parameters: dict[str, Any]) -> None:
        self._database.run(lambda connection: connection.execute(query.encode(), parameters))

    def _one(self, query: str, parameters: dict[str, Any]) -> tuple[Any, ...] | None:
        return self._database.run(
            lambda connection: connection.execute(query.encode(), parameters).fetchone()
        )
