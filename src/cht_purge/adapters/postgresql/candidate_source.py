"""Candidates and their outcome per target, kept in PostgreSQL.

Only final outcomes are stored: a candidate without an outcome row for a target is pending for it.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, LiteralString

from cht_purge.domain.candidates import Candidate, CandidateCursor, CandidateSlice
from cht_purge.domain.identifiers import CandidateId
from cht_purge.domain.outcomes import Outcome, OutcomeStatus
from cht_purge.domain.progress import PartitionProgress
from cht_purge.domain.targets import Target
from cht_purge.domain.verification import CheckSlice, Sampling, VerificationScope

from .connection import Connection
from .database import Database
from .errors import RecordKeepingError, record_keeping, unexpected

# A window of rows is read in index order (the inner LIMIT makes that the plan whatever the
# statistics say), then each row is checked for an outcome with one primary-key probe.
_OWN_OUTCOME: LiteralString = (
    " LEFT JOIN LATERAL (SELECT 1 AS done FROM outcome o"
    " WHERE o.list = %(list)s AND o.target = %(target)s"
    " AND o.partition = w.partition AND o.candidate_id = w.candidate_id"
    " LIMIT 1) own ON true"
)

_WINDOW: LiteralString = (
    "SELECT w.candidate_id, w.partition, w.form, w.prerequisite, own.done IS NULL FROM ("
    "SELECT c.candidate_id, c.partition, c.form, NULL::text AS prerequisite FROM candidate c"
    " WHERE c.list = %(list)s"
    " AND (c.partition, c.candidate_id) {op} (%(partition)s, %(position)s)"
    " ORDER BY c.partition, c.candidate_id LIMIT %(window)s) w"
    + _OWN_OUTCOME
    + " ORDER BY w.partition, w.candidate_id"
)

_WINDOW_AFTER_PREREQUISITE: LiteralString = (
    "SELECT w.candidate_id, w.partition, k.form, w.prerequisite, own.done IS NULL FROM ("
    "SELECT p.candidate_id, p.partition, p.status AS prerequisite FROM outcome p"
    " WHERE p.list = %(list)s AND p.target = %(requires)s"
    " AND (p.partition, p.candidate_id) {op} (%(partition)s, %(position)s)"
    " ORDER BY p.partition, p.candidate_id LIMIT %(window)s) w"
    " CROSS JOIN LATERAL (SELECT form FROM candidate c"
    " WHERE c.list = %(list)s AND c.candidate_id = w.candidate_id LIMIT 1) k"
    + _OWN_OUTCOME
    + " ORDER BY w.partition, w.candidate_id"
)

_MIN_WINDOW = 500

_RECORD: LiteralString = """
    WITH settled AS (
        INSERT INTO outcome (list, target, candidate_id, partition, status, reason, run_id,
                             batch_number, recorded_at)
        SELECT %(list)s, %(target)s, u.candidate_id, c.partition, u.status, u.reason, u.run_id,
               u.batch_number, u.recorded_at
        FROM unnest(%(ids)s::text[], %(statuses)s::text[], %(reasons)s::text[],
                    %(runs)s::text[], %(batches)s::integer[], %(times)s::timestamptz[])
             AS u(candidate_id, status, reason, run_id, batch_number, recorded_at)
        JOIN candidate c ON c.list = %(list)s AND c.candidate_id = u.candidate_id
        ON CONFLICT (list, target, candidate_id) DO NOTHING
        RETURNING partition, status
    )
    INSERT INTO outcome_count (list, target, partition, status, n)
    SELECT %(list)s, %(target)s, partition, status, count(*) FROM settled
    GROUP BY partition, status
    ON CONFLICT (list, target, partition, status)
    DO UPDATE SET n = outcome_count.n + excluded.n
"""


# One partition at a time, in index order; the filters are checked row by row as the index is
# read, so a slice costs its rows plus the purged candidates it passes over.
_PURGED: LiteralString = (
    "SELECT o.candidate_id, p.status FROM outcome o"
    " LEFT JOIN LATERAL (SELECT status FROM outcome q WHERE q.list = o.list"
    " AND q.target = %(requires)s AND q.candidate_id = o.candidate_id) p ON true"
    " WHERE o.list = %(list)s AND o.target = %(target)s AND o.partition = %(partition)s"
    " AND o.candidate_id > %(position)s AND o.status = 'purged'"
    " AND (%(after)s::timestamptz IS NULL OR o.recorded_at >= %(after)s)"
    " AND (%(before)s::timestamptz IS NULL OR o.recorded_at < %(before)s)"
    " AND (%(threshold)s::bigint IS NULL"
    " OR hashtextextended(o.candidate_id, %(seed)s) < %(threshold)s)"
    " ORDER BY o.candidate_id LIMIT %(limit)s"
)


def sample_threshold(sampling: Sampling | None) -> int | None:
    """A candidate is sampled when hashtextextended(id, seed), a signed 64-bit value, is below
    this threshold; ``None`` when every candidate is."""
    if sampling is None or sampling.fraction >= 1:
        return None
    return int(sampling.fraction * 2**64) - 2**63


def _query(template: LiteralString, strict: bool) -> bytes:
    return template.replace("{op}", ">" if strict else ">=").encode()


class PostgresCandidateSource:
    """Hands out pending candidates in ascending (partition, candidate id) order.

    A run starts at the target's frontier, before which every candidate has an outcome, and
    moves it forward; a related target walks the outcomes of its prerequisite. One run per target
    at a time is enforced by the audit log's lock. An outcome is only ever inserted once, so a
    repeated or late record never counts twice.
    """

    def __init__(self, database: Database, list_name: str) -> None:
        self._database = database
        self._list = list_name

    def fingerprint(self) -> str:
        return f"postgresql:{self._list}"

    @record_keeping
    def register(self, target: Target) -> bool:
        """Record the target; every candidate is then pending for it. ``False`` if known."""
        return self._database.run(lambda connection: self._register(connection, target))

    def _register(self, connection: Connection, target: Target) -> bool:
        with connection.transaction():
            connection.execute(
                "INSERT INTO candidate_list (name) VALUES (%s) ON CONFLICT DO NOTHING",
                (self._list,),
            )
            known = connection.execute(
                "SELECT database, document_id_template, requires FROM target"
                " WHERE list = %s AND name = %s",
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
            if target.requires is not None and not _frontier_row(
                connection, self._list, target.requires
            ):
                raise RecordKeepingError(
                    f"target {target.name!r} requires target {target.requires!r}, which has "
                    f"never run on list {self._list!r}; run it first"
                )
            connection.execute(
                "INSERT INTO target (list, name, database, document_id_template, requires)"
                " VALUES (%s, %s, %s, %s, %s)",
                (self._list, target.name, *wanted),
            )
        return True

    @unexpected
    def next_pending(
        self, target: Target, after: CandidateCursor | None, limit: int
    ) -> CandidateSlice | None:
        rows = self._database.run(
            lambda connection: self._pending(connection, target, after, limit)
        )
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

    def _pending(
        self,
        connection: Connection,
        target: Target,
        after: CandidateCursor | None,
        limit: int,
    ) -> list[tuple[Any, ...]]:
        if after is not None:
            start, strict = (after.partition, after.position), True
        else:
            start, strict = self._advance_frontier(connection, target), False
        rows, _ = self._scan(connection, target, start, strict, limit)
        return rows

    def _scan(
        self,
        connection: Connection,
        target: Target,
        start: tuple[str, str],
        strict: bool,
        limit: int,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, str] | None]:
        """Up to ``limit`` pending rows from ``start`` on, and the last row read, if any."""
        template = _WINDOW if target.requires is None else _WINDOW_AFTER_PREREQUISITE
        parameters: dict[str, Any] = {
            "list": self._list,
            "target": target.name,
            "requires": target.requires,
            "window": max(limit * 4, _MIN_WINDOW),
        }
        pending: list[tuple[Any, ...]] = []
        last: tuple[str, str] | None = None
        while len(pending) < limit:
            parameters["partition"], parameters["position"] = start
            rows = connection.execute(_query(template, strict), parameters).fetchall()
            if not rows:
                break
            pending.extend(row[:4] for row in rows if row[4])
            last = start = (str(rows[-1][1]), str(rows[-1][0]))
            strict = True
            if len(rows) < parameters["window"]:
                break
        return pending[:limit], last

    def _advance_frontier(self, connection: Connection, target: Target) -> tuple[str, str]:
        """Move the target's frontier to its first candidate without an outcome."""
        row = _frontier_row(connection, self._list, target.name)
        frontier = (row[0], row[1] or "") if row and row[0] is not None else ("", "")
        first, last = self._scan(connection, target, frontier, False, 1)
        if first:
            moved = (str(first[0][1]), str(first[0][0]))
        elif last is not None:
            moved = last
        else:
            return frontier
        if row is not None and moved != frontier:
            connection.execute(
                "UPDATE target SET frontier_partition = %s, frontier_candidate = %s"
                " WHERE list = %s AND name = %s",
                (*moved, self._list, target.name),
            )
        return moved

    @unexpected
    def progress(self, target: Target) -> tuple[PartitionProgress, ...]:
        """Read from counters kept with every write: no scan of candidates or outcomes."""

        def work(connection: Connection) -> tuple[PartitionProgress, ...]:
            if _frontier_row(connection, self._list, target.name) is None:
                sizes = connection.execute(
                    "SELECT partition, candidates FROM partition_size WHERE list = %s"
                    " ORDER BY partition",
                    (self._list,),
                ).fetchall()
                return tuple(PartitionProgress(key, n, 0, 0, 0, n) for key, n in sizes)
            rows = connection.execute(
                "SELECT partition, total, purged, absent, skipped, pending FROM progress"
                " WHERE list = %s AND target = %s ORDER BY partition",
                (self._list, target.name),
            ).fetchall()
            return tuple(PartitionProgress(*row) for row in rows)

        return self._database.run(work)

    @unexpected
    def purged_population(self, target: Target, partitions: tuple[str, ...]) -> int:
        row = self._database.run(
            lambda connection: connection.execute(
                "SELECT coalesce(sum(n), 0) FROM outcome_count WHERE list = %s AND target = %s"
                " AND status = 'purged' AND (cardinality(%s::text[]) = 0 OR partition = ANY(%s))",
                (self._list, target.name, list(partitions), list(partitions)),
            ).fetchone()
        )
        return int(row[0]) if row else 0

    @unexpected
    def purged_candidates(
        self, target: Target, ids: Sequence[CandidateId]
    ) -> tuple[Candidate, ...]:
        if not ids:
            return ()
        rows = self._database.run(
            lambda connection: connection.execute(
                "SELECT o.candidate_id, o.partition, p.status FROM unnest(%(ids)s::text[])"
                " WITH ORDINALITY AS u(candidate_id, n)"
                " JOIN outcome o ON o.list = %(list)s AND o.target = %(target)s"
                " AND o.candidate_id = u.candidate_id AND o.status = 'purged'"
                " LEFT JOIN outcome p ON p.list = o.list AND p.target = %(requires)s"
                " AND p.candidate_id = o.candidate_id ORDER BY u.n",
                {
                    "ids": list(ids),
                    "list": self._list,
                    "target": target.name,
                    "requires": target.requires,
                },
            ).fetchall()
        )
        return tuple(
            Candidate(
                CandidateId(candidate_id),
                partition,
                prerequisite=OutcomeStatus(status) if status else None,
            )
            for candidate_id, partition, status in rows
        )

    @unexpected
    def next_purged(
        self,
        target: Target,
        scope: VerificationScope,
        sampling: Sampling | None,
        after: CandidateCursor | None,
        limit: int,
    ) -> CheckSlice | None:
        def work(connection: Connection) -> CheckSlice | None:
            known = connection.execute(
                "SELECT partition FROM partition_size WHERE list = %s ORDER BY partition",
                (self._list,),
            ).fetchall()
            partitions = [str(row[0]) for row in known]
            if scope.partitions:
                partitions = [p for p in partitions if p in scope.partitions]
            if after is not None:
                partitions = [p for p in partitions if p >= after.partition]
            parameters: dict[str, Any] = {
                "list": self._list,
                "target": target.name,
                "requires": target.requires,
                "after": scope.purged_after,
                "before": scope.purged_before,
                "seed": sampling.seed if sampling else 0,
                "threshold": sample_threshold(sampling),
                "limit": limit,
            }
            for partition in partitions:
                parameters["partition"] = partition
                same = after is not None and partition == after.partition
                parameters["position"] = after.position if after is not None and same else ""
                rows = connection.execute(_PURGED, parameters).fetchall()
                if rows:
                    candidates = tuple(
                        Candidate(
                            CandidateId(candidate_id),
                            partition,
                            prerequisite=OutcomeStatus(status) if status else None,
                        )
                        for candidate_id, status in rows
                    )
                    return CheckSlice(candidates, CandidateCursor(partition, candidates[-1].id))
            return None

        return self._database.run(work)

    @unexpected
    def record_outcomes(self, target: Target, outcomes: Sequence[Outcome]) -> None:
        if not outcomes:
            return
        parameters = {
            "list": self._list,
            "target": target.name,
            "ids": [o.candidate_id for o in outcomes],
            "statuses": [o.status.value for o in outcomes],
            "reasons": [o.reason or None for o in outcomes],
            "runs": [o.run_id for o in outcomes],
            "batches": [o.batch_number for o in outcomes],
            "times": [o.recorded_at for o in outcomes],
        }
        self._database.run(lambda connection: connection.execute(_RECORD, parameters))


def _frontier_row(
    connection: Connection, list_name: str, name: str
) -> tuple[str | None, str | None] | None:
    """The target's frontier, ``(None, None)`` at the start; ``None`` if not registered."""
    row = connection.execute(
        "SELECT frontier_partition, frontier_candidate FROM target WHERE list = %s AND name = %s",
        (list_name, name),
    ).fetchone()
    return None if row is None else (row[0], row[1])
