"""Candidates and their outcome per target, kept in PostgreSQL."""

from __future__ import annotations

from collections.abc import Sequence

import psycopg

from cht_purge.domain.candidates import Candidate, CandidateCursor, CandidateSlice
from cht_purge.domain.identifiers import CandidateId
from cht_purge.domain.outcomes import SATISFIES_PREREQUISITE, Outcome, OutcomeStatus
from cht_purge.domain.progress import PartitionProgress
from cht_purge.domain.targets import Target

from .errors import RecordKeepingError, record_keeping, unexpected

_SATISFYING = [status.value for status in SATISFIES_PREREQUISITE]

_PENDING_OF_REGISTERED = """
    SELECT o.candidate_id, o.partition, c.form, p.status
    FROM outcome o
    JOIN candidate c ON c.list = o.list AND c.candidate_id = o.candidate_id
    LEFT JOIN outcome p
        ON p.list = o.list AND p.target = %(requires)s AND p.candidate_id = o.candidate_id
    WHERE o.list = %(list)s AND o.target = %(target)s AND o.status = 'pending'
      AND (o.partition, o.candidate_id) > (%(partition)s, %(position)s)
      AND (%(requires)s::text IS NULL OR p.status = ANY(%(satisfying)s))
    ORDER BY o.partition, o.candidate_id
    LIMIT %(limit)s
"""

_PENDING_OF_UNREGISTERED = """
    SELECT c.candidate_id, c.partition, c.form, p.status
    FROM candidate c
    LEFT JOIN outcome p
        ON p.list = c.list AND p.target = %(requires)s AND p.candidate_id = c.candidate_id
    WHERE c.list = %(list)s
      AND (c.partition, c.candidate_id) > (%(partition)s, %(position)s)
      AND (%(requires)s::text IS NULL OR p.status = ANY(%(satisfying)s))
    ORDER BY c.partition, c.candidate_id
    LIMIT %(limit)s
"""

_RECORD = """
    UPDATE outcome o
    SET status = u.status, reason = u.reason, run_id = u.run_id,
        batch_number = u.batch_number, recorded_at = u.recorded_at
    FROM unnest(%(ids)s::text[], %(statuses)s::text[], %(reasons)s::text[], %(runs)s::text[],
                %(batches)s::integer[], %(times)s::timestamptz[])
         AS u(candidate_id, status, reason, run_id, batch_number, recorded_at)
    WHERE o.list = %(list)s AND o.target = %(target)s
      AND o.candidate_id = u.candidate_id AND o.status = 'pending'
"""


class PostgresCandidateSource:
    """Hands out pending candidates in ascending (partition, candidate id) order.

    One run per target at a time is enforced by the audit log's lock; recording an outcome only
    ever moves a candidate out of pending, so a repeated or late record never counts twice.
    """

    def __init__(self, connection: psycopg.Connection, list_name: str) -> None:
        self._connection = connection
        self._list = list_name

    def fingerprint(self) -> str:
        return f"postgresql:{self._list}"

    @record_keeping
    def register(self, target: Target) -> bool:
        """Record the target and make every candidate pending for it; ``False`` if known."""
        with self._connection.transaction():
            self._connection.execute(
                "INSERT INTO candidate_list (name) VALUES (%s) ON CONFLICT DO NOTHING",
                (self._list,),
            )
            known = self._connection.execute(
                "SELECT database, document_id_template, requires FROM target"
                " WHERE list = %s AND name = %s FOR UPDATE",
                (self._list, target.name),
            ).fetchone()
            wanted = (target.database, target.document_id_template.template, target.requires)
            if known is not None:
                if tuple(known) != wanted:
                    raise RecordKeepingError(
                        f"target {target.name!r} of list {self._list!r} is registered with "
                        f"database, template and prerequisite {tuple(known)}, not {wanted}"
                    )
                return False
            if target.requires is not None and not self._registered(target.requires):
                raise RecordKeepingError(
                    f"target {target.name!r} requires target {target.requires!r}, which has "
                    f"never run on list {self._list!r}; run it first"
                )
            self._connection.execute(
                "INSERT INTO target (list, name, database, document_id_template, requires)"
                " VALUES (%s, %s, %s, %s, %s)",
                (self._list, target.name, *wanted),
            )
            self._connection.execute(
                "INSERT INTO outcome (list, target, candidate_id, partition)"
                " SELECT list, %s, candidate_id, partition FROM candidate WHERE list = %s",
                (target.name, self._list),
            )
        return True

    def _registered(self, name: str) -> bool:
        row = self._connection.execute(
            "SELECT 1 FROM target WHERE list = %s AND name = %s", (self._list, name)
        ).fetchone()
        return row is not None

    @unexpected
    def next_pending(
        self, target: Target, after: CandidateCursor | None, limit: int
    ) -> CandidateSlice | None:
        query = (
            _PENDING_OF_REGISTERED if self._registered(target.name) else _PENDING_OF_UNREGISTERED
        )
        rows = self._connection.execute(
            query,
            {
                "list": self._list,
                "target": target.name,
                "requires": target.requires,
                "satisfying": _SATISFYING,
                "partition": after.partition if after else "",
                "position": after.position if after else "",
                "limit": limit,
            },
        ).fetchall()
        if not rows:
            return None
        partition = rows[0][1]
        candidates = tuple(
            Candidate(
                CandidateId(candidate_id),
                partition,
                form,
                OutcomeStatus(prerequisite) if prerequisite else None,
            )
            for candidate_id, row_partition, form, prerequisite in rows
            if row_partition == partition
        )
        return CandidateSlice(candidates, CandidateCursor(partition, candidates[-1].id))

    @unexpected
    def progress(self, target: Target) -> tuple[PartitionProgress, ...]:
        if not self._registered(target.name):
            rows = self._connection.execute(
                "SELECT partition, count(*) FROM candidate WHERE list = %s"
                " GROUP BY partition ORDER BY partition",
                (self._list,),
            ).fetchall()
            return tuple(PartitionProgress(key, n, 0, 0, 0, n) for key, n in rows)
        rows = self._connection.execute(
            "SELECT partition, total, purged, absent, skipped, pending FROM progress"
            " WHERE list = %s AND target = %s ORDER BY partition",
            (self._list, target.name),
        ).fetchall()
        return tuple(PartitionProgress(*row) for row in rows)

    @unexpected
    def record_outcomes(self, target: Target, outcomes: Sequence[Outcome]) -> None:
        if not outcomes:
            return
        self._connection.execute(
            _RECORD,
            {
                "list": self._list,
                "target": target.name,
                "ids": [o.candidate_id for o in outcomes],
                "statuses": [o.status.value for o in outcomes],
                "reasons": [o.reason or None for o in outcomes],
                "runs": [o.run_id for o in outcomes],
                "batches": [o.batch_number for o in outcomes],
                "times": [o.recorded_at for o in outcomes],
            },
        )
