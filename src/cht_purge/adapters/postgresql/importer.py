"""Loading candidate files into a candidate list, one file per transaction, with COPY."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import replace
from typing import LiteralString, cast

import psycopg

from cht_purge.application.ports import (
    CandidateImportBusyError,
    CandidateImportRefusedError,
    CandidateReading,
    Clock,
)
from cht_purge.domain.candidate_files import (
    CandidateFile,
    FileImport,
    ImportSummary,
    PartitionCount,
)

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
        self._held: dict[int, str] = {}

    @record_keeping
    def begin(self, list_name: str, source: str, expected_rows: int | None) -> int:
        lock = f"cht_purge:import:{list_name}"
        if not self._database.try_lock(lock):
            raise CandidateImportBusyError(f"another import into list {list_name!r} is running")
        try:
            row = self._database.run(
                lambda connection: _begin(connection, list_name, source, expected_rows, self._clock)
            )
        except BaseException:
            self._database.unlock(lock)
            raise
        self._held[row] = lock
        return row

    @record_keeping
    def earlier(self, list_name: str, file: CandidateFile) -> FileImport | None:
        return self._database.run(lambda connection: _earlier(connection, list_name, file))

    @record_keeping
    def load(
        self,
        import_run: int,
        list_name: str,
        file: CandidateFile,
        read: Callable[[], AbstractContextManager[CandidateReading]],
    ) -> FileImport:
        return self._database.run(
            lambda connection: self._load(connection, import_run, list_name, file, read)
        )

    @record_keeping
    def end(self, import_run: int, summary: ImportSummary) -> None:
        try:
            self._database.run(
                lambda connection: _end(connection, import_run, summary, self._clock)
            )
            if summary.loaded:
                self._database.run(lambda connection: connection.execute("ANALYZE candidate"))
        finally:
            lock = self._held.pop(import_run, None)
            if lock is not None:
                self._database.unlock(lock)

    def _load(
        self,
        connection: Connection,
        import_run: int,
        list_name: str,
        file: CandidateFile,
        read: Callable[[], AbstractContextManager[CandidateReading]],
    ) -> FileImport:
        started = self._clock.now()
        with connection.transaction(), connection.cursor() as cursor:
            committed = cursor.execute(
                "SELECT id FROM candidate_import"
                " WHERE run_id = %s AND source = %s AND source_checksum = %s",
                (import_run, file.location, file.checksum),
            ).fetchone()
            if committed is not None:
                return replace(_stored(cursor, int(committed[0]), file), earlier=False)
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
            _validate(cursor)
            cursor.execute(
                "INSERT INTO candidate_list (name) VALUES (%s) ON CONFLICT DO NOTHING", (list_name,)
            )
            row = cursor.execute(
                "INSERT INTO candidate_import (list, source, file_sha256, started_at, run_id,"
                " source_size, source_checksum) VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING id",
                (list_name, file.location, sha256, started, import_run, file.size, file.checksum),
            ).fetchone()
            assert row is not None
            import_id = int(row[0])
            cursor.execute(
                "CREATE TEMP TABLE inserted (candidate_id text, partition text) ON COMMIT DROP"
            )
            cursor.execute(
                "WITH added AS ("
                " INSERT INTO candidate (list, candidate_id, form, partition, import_id)"
                " SELECT DISTINCT %s, candidate_id, form, partition, %s::bigint FROM staged"
                " ORDER BY candidate_id"
                " ON CONFLICT DO NOTHING RETURNING candidate_id, partition)"
                " INSERT INTO inserted SELECT candidate_id, partition FROM added",
                (list_name, import_id),
            )
            cursor.execute("ANALYZE inserted")
            _refuse_changes(cursor, list_name)
            cursor.execute(
                "INSERT INTO partition_size (list, partition, candidates)"
                " SELECT %s, partition, count(*) FROM inserted GROUP BY partition"
                " ON CONFLICT (list, partition)"
                " DO UPDATE SET candidates = partition_size.candidates + excluded.candidates",
                (list_name,),
            )
            cursor.execute(
                "UPDATE target t SET frontier_partition = f.partition,"
                " frontier_candidate = f.candidate_id"
                " FROM (SELECT partition, candidate_id FROM inserted"
                "       ORDER BY partition, candidate_id LIMIT 1) f"
                " WHERE t.list = %s AND t.frontier_partition IS NOT NULL"
                " AND (f.partition, f.candidate_id) < (t.frontier_partition, t.frontier_candidate)",
                (list_name,),
            )
            counts = tuple(
                PartitionCount(str(p), int(rows), int(new), int(distinct) - int(new))
                for p, rows, distinct, new in cursor.execute(
                    "SELECT s.partition, s.rows, s.distinct_ids, coalesce(n.new, 0)"
                    " FROM (SELECT partition, count(*) AS rows,"
                    "       count(DISTINCT candidate_id) AS distinct_ids"
                    "       FROM staged GROUP BY partition) s"
                    " LEFT JOIN (SELECT partition, count(*) AS new FROM inserted"
                    "       GROUP BY partition) n"
                    " USING (partition) ORDER BY s.partition"
                ).fetchall()
            )
            imported = FileImport(file, import_id, sha256, counts)
            cursor.executemany(
                "INSERT INTO candidate_import_partition"
                " (import_id, partition, rows_read, rows_inserted, rows_unchanged)"
                " VALUES (%s, %s, %s, %s, %s)",
                [(import_id, c.partition, c.rows, c.new, c.known) for c in counts],
            )
            cursor.execute(
                "UPDATE candidate_import SET rows_read = %s, rows_inserted = %s,"
                " rows_unchanged = %s, finished_at = %s WHERE id = %s",
                (imported.rows, imported.new, imported.known, self._clock.now(), import_id),
            )
        return imported


def _begin(
    connection: Connection, list_name: str, source: str, expected: int | None, clock: Clock
) -> int:
    with connection.transaction():
        connection.execute(
            "INSERT INTO candidate_list (name) VALUES (%s) ON CONFLICT DO NOTHING", (list_name,)
        )
        row = connection.execute(
            "INSERT INTO candidate_import_run (list, source, expected_rows, started_at)"
            " VALUES (%s, %s, %s, %s) RETURNING id",
            (list_name, source, expected, clock.now()),
        ).fetchone()
    assert row is not None
    return int(row[0])


def _stored(
    cursor: psycopg.Cursor[tuple[object, ...]], import_id: int, file: CandidateFile
) -> FileImport:
    sha256 = cursor.execute(
        "SELECT file_sha256 FROM candidate_import WHERE id = %s", (import_id,)
    ).fetchone()
    assert sha256 is not None
    counts = tuple(
        PartitionCount(str(p), int(cast(int, r)), int(cast(int, n)), int(cast(int, k)))
        for p, r, n, k in cursor.execute(
            "SELECT partition, rows_read, rows_inserted, rows_unchanged"
            " FROM candidate_import_partition WHERE import_id = %s ORDER BY partition",
            (import_id,),
        ).fetchall()
    )
    return FileImport(file, import_id, str(sha256[0]), counts, earlier=True)


def _earlier(connection: Connection, list_name: str, file: CandidateFile) -> FileImport | None:
    with connection.cursor() as cursor:
        row = cursor.execute(
            "SELECT id FROM candidate_import WHERE list = %s AND source = %s"
            " AND source_size = %s AND source_checksum = %s AND finished_at IS NOT NULL"
            " ORDER BY id DESC LIMIT 1",
            (list_name, file.location, file.size, file.checksum),
        ).fetchone()
        return None if row is None else _stored(cursor, int(cast(int, row[0])), file)


def _end(connection: Connection, import_run: int, summary: ImportSummary, clock: Clock) -> None:
    connection.execute(
        "UPDATE candidate_import_run SET finished_at = %s, files_listed = %s, files_empty = %s,"
        " files_earlier = %s, files_loaded = %s, source_rows = %s, rows_read = %s,"
        " rows_inserted = %s, rows_unchanged = %s, result = %s, failure = %s"
        " WHERE id = %s AND finished_at IS NULL",
        (
            clock.now(),
            summary.listed,
            summary.empty,
            len(summary.earlier),
            len(summary.loaded),
            summary.rows,
            summary.loaded_rows,
            summary.loaded_new,
            summary.loaded_known,
            summary.result.value,
            summary.failure,
            import_run,
        ),
    )


def _validate(cursor: psycopg.Cursor[tuple[object, ...]]) -> None:
    """Checks of the file on its own."""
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


# Only the rows the insert left alone were known before; each is compared with one primary-key
# probe, so the check costs the file's known rows, never the size of the list.
_CHANGED: LiteralString = (
    "WITH known AS ("
    " SELECT DISTINCT s.candidate_id, s.form, s.partition FROM staged s"
    " WHERE NOT EXISTS (SELECT 1 FROM inserted i WHERE i.candidate_id = s.candidate_id)"
    " ORDER BY s.candidate_id),"
    " changed AS ("
    " SELECT k.candidate_id FROM known k"
    " CROSS JOIN LATERAL (SELECT form, partition FROM candidate c"
    " WHERE c.list = %s AND c.candidate_id = k.candidate_id LIMIT 1) c"
    " WHERE c.form IS DISTINCT FROM k.form OR c.partition <> k.partition)"
    " SELECT (SELECT count(*) FROM changed),"
    " array(SELECT candidate_id FROM changed ORDER BY candidate_id LIMIT %s)"
)


def _refuse_changes(cursor: psycopg.Cursor[tuple[object, ...]], list_name: str) -> None:
    changed = cursor.execute(_CHANGED, (list_name, SAMPLE)).fetchone()
    if changed and changed[0]:
        raise CandidateImportError(
            f"{changed[0]} candidate(s) already in list {list_name!r} differ in form or "
            f"partition; refusing to change them: {', '.join(cast(list[str], changed[1]))}"
        )
