"""Loading candidate files into a candidate list, one file per transaction, with COPY."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractContextManager
from typing import cast

import psycopg

from cht_purge.application.ports import CandidateImportRefusedError, CandidateReading, Clock
from cht_purge.domain.candidate_files import CandidateFile, FileImport, PartitionCount

from .connection import Connection
from .database import Database
from .errors import RecordKeepingError, record_keeping

SAMPLE = 5


class CandidateImportError(RecordKeepingError, CandidateImportRefusedError):
    """The file was not imported; nothing changed."""


def _sample(rows: list[tuple[object, ...]]) -> str:
    return ", ".join(str(row[0]) for row in rows[:SAMPLE])


class PostgresCandidateLoader:
    """Known candidates with the same form and partition are left as they are; a known candidate
    with a different form or partition makes the whole file fail. Safe to run again."""

    def __init__(self, database: Database, clock: Clock) -> None:
        self._database = database
        self._clock = clock

    @record_keeping
    def load(
        self,
        list_name: str,
        file: CandidateFile,
        read: Callable[[], AbstractContextManager[CandidateReading]],
    ) -> FileImport:
        imported = self._database.run(
            lambda connection: self._load(connection, list_name, file, read)
        )
        self._database.run(lambda connection: connection.execute("ANALYZE candidate"))
        return imported

    def _load(
        self,
        connection: Connection,
        list_name: str,
        file: CandidateFile,
        read: Callable[[], AbstractContextManager[CandidateReading]],
    ) -> FileImport:
        started = self._clock.now()
        with connection.transaction(), connection.cursor() as cursor:
            cursor.execute(
                "CREATE TEMP TABLE staged (candidate_id text, form text, partition text)"
                " ON COMMIT DROP"
            )
            with (
                read() as reading,
                cursor.copy("COPY staged (candidate_id, form, partition) FROM STDIN") as copy,
            ):
                for candidate in reading:
                    copy.write_row((candidate.id, candidate.form, candidate.partition))
                sha256 = reading.sha256
            cursor.execute("ANALYZE staged")
            _validate(cursor, list_name)
            cursor.execute(
                "INSERT INTO candidate_list (name) VALUES (%s) ON CONFLICT DO NOTHING", (list_name,)
            )
            row = cursor.execute(
                "INSERT INTO candidate_import (list, source, file_sha256, started_at)"
                " VALUES (%s, %s, %s, %s) RETURNING id",
                (list_name, file.location, sha256, started),
            ).fetchone()
            assert row is not None
            import_id = int(row[0])
            cursor.execute(
                "INSERT INTO candidate (list, candidate_id, form, partition, import_id)"
                " SELECT DISTINCT %s, candidate_id, form, partition, %s FROM staged"
                " ON CONFLICT DO NOTHING",
                (list_name, import_id),
            )
            cursor.execute(
                "INSERT INTO partition_size (list, partition, candidates)"
                " SELECT list, partition, count(*) FROM candidate"
                " WHERE list = %s AND import_id = %s GROUP BY list, partition"
                " ON CONFLICT (list, partition)"
                " DO UPDATE SET candidates = partition_size.candidates + excluded.candidates",
                (list_name, import_id),
            )
            cursor.execute(
                "UPDATE target t SET frontier_partition = f.partition,"
                " frontier_candidate = f.candidate_id"
                " FROM (SELECT partition, candidate_id FROM candidate"
                "       WHERE list = %(list)s AND import_id = %(import)s"
                "       ORDER BY partition, candidate_id LIMIT 1) f"
                " WHERE t.list = %(list)s AND t.frontier_partition IS NOT NULL"
                " AND (f.partition, f.candidate_id) < (t.frontier_partition, t.frontier_candidate)",
                {"list": list_name, "import": import_id},
            )
            counts = tuple(
                PartitionCount(str(p), int(rows), int(new), int(distinct) - int(new))
                for p, rows, distinct, new in cursor.execute(
                    "SELECT s.partition, s.rows, s.distinct_ids, coalesce(n.new, 0)"
                    " FROM (SELECT partition, count(*) AS rows,"
                    "       count(DISTINCT candidate_id) AS distinct_ids"
                    "       FROM staged GROUP BY partition) s"
                    " LEFT JOIN (SELECT partition, count(*) AS new FROM candidate"
                    "       WHERE list = %s AND import_id = %s GROUP BY partition) n"
                    " USING (partition) ORDER BY s.partition",
                    (list_name, import_id),
                ).fetchall()
            )
            imported = FileImport(file, import_id, sha256, counts)
            cursor.execute(
                "UPDATE candidate_import SET rows_read = %s, rows_inserted = %s,"
                " rows_unchanged = %s, finished_at = %s WHERE id = %s",
                (imported.rows, imported.new, imported.known, self._clock.now(), import_id),
            )
        return imported


def _validate(cursor: psycopg.Cursor[tuple[object, ...]], list_name: str) -> None:
    empty = cursor.execute(
        "SELECT count(*) FROM staged"
        " WHERE coalesce(candidate_id, '') = '' OR coalesce(partition, '') = ''"
    ).fetchone()
    if empty and empty[0]:
        raise CandidateImportError(f"{empty[0]} row(s) have an empty id or partition")
    contradictions = cursor.execute(
        "SELECT candidate_id FROM staged GROUP BY candidate_id"
        " HAVING count(DISTINCT (coalesce(form, ''), partition)) > 1"
        " ORDER BY candidate_id LIMIT %s",
        (SAMPLE,),
    ).fetchall()
    if contradictions:
        raise CandidateImportError(
            "candidate(s) listed more than once with different form or partition: "
            + _sample(contradictions)
        )
    changed = cursor.execute(
        "WITH changed AS ("
        " SELECT DISTINCT s.candidate_id FROM staged s JOIN candidate c"
        " ON c.list = %s AND c.candidate_id = s.candidate_id"
        " WHERE c.form IS DISTINCT FROM s.form OR c.partition <> s.partition)"
        " SELECT (SELECT count(*) FROM changed),"
        " array(SELECT candidate_id FROM changed ORDER BY candidate_id LIMIT %s)",
        (list_name, SAMPLE),
    ).fetchone()
    if changed and changed[0]:
        raise CandidateImportError(
            f"{changed[0]} candidate(s) already in list {list_name!r} differ in form or "
            f"partition; refusing to change them: {', '.join(cast(list[str], changed[1]))}"
        )
