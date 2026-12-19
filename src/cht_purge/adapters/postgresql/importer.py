"""Bulk loading of a candidate list from CSV with COPY."""

from __future__ import annotations

import csv
import hashlib
from dataclasses import dataclass
from pathlib import Path
from typing import cast

import psycopg
from psycopg import sql

from cht_purge.application.ports import Clock

from .connection import Connection
from .database import Database
from .errors import RecordKeepingError, record_keeping

COLUMNS = {"id": "candidate_id", "form": "form", "partition": "partition"}
REQUIRED = {"id", "partition"}
CHUNK = 1 << 20
SAMPLE = 5


class CandidateImportError(RecordKeepingError):
    """The file was not imported; nothing changed."""


@dataclass(frozen=True)
class ImportReport:
    import_id: int
    rows_read: int
    rows_inserted: int
    rows_unchanged: int
    file_sha256: str


def _header(path: Path) -> list[str]:
    try:
        with path.open(encoding="utf-8", newline="") as handle:
            header = next(csv.reader(handle), [])
    except OSError as error:
        raise CandidateImportError(f"cannot read {path}: {error.strerror}") from None
    names = [name.strip() for name in header]
    if (
        not set(names) >= REQUIRED
        or not set(names) <= set(COLUMNS)
        or len(set(names)) != len(names)
    ):
        raise CandidateImportError(
            f"{path}: header must name the columns id and partition, optionally form, "
            f"and nothing else; found {header}"
        )
    return names


def _sample(rows: list[tuple[object, ...]]) -> str:
    return ", ".join(str(row[0]) for row in rows[:SAMPLE])


@record_keeping
def import_candidates(database: Database, list_name: str, path: Path, clock: Clock) -> ImportReport:
    """Add the file's candidates to the list in one transaction.

    Known candidates with the same form and partition are left as they are; a known candidate
    with a different form or partition makes the whole import fail. Safe to run again.
    """
    names = _header(path)
    return database.run(lambda connection: _import(connection, list_name, path, names, clock))


def _import(
    connection: Connection, list_name: str, path: Path, names: list[str], clock: Clock
) -> ImportReport:
    digest = hashlib.sha256()
    with connection.transaction(), connection.cursor() as cursor:
        cursor.execute(
            "CREATE TEMP TABLE staged (candidate_id text, form text, partition text) ON COMMIT DROP"
        )
        copy = sql.SQL("COPY staged ({}) FROM STDIN WITH (FORMAT csv, HEADER true)").format(
            sql.SQL(", ").join(sql.Identifier(COLUMNS[name]) for name in names)
        )
        with path.open("rb") as handle, cursor.copy(copy) as stream:
            while chunk := handle.read(CHUNK):
                digest.update(chunk)
                stream.write(chunk)
        cursor.execute("UPDATE staged SET form = NULLIF(form, '')")
        cursor.execute("ANALYZE staged")
        _validate(cursor, list_name)
        cursor.execute(
            "INSERT INTO candidate_list (name) VALUES (%s) ON CONFLICT DO NOTHING", (list_name,)
        )
        row = cursor.execute(
            "INSERT INTO candidate_import (list, source, file_sha256, started_at)"
            " VALUES (%s, %s, %s, %s) RETURNING id",
            (list_name, path.name, digest.hexdigest(), clock.now()),
        ).fetchone()
        assert row is not None
        import_id = int(row[0])
        cursor.execute(
            "INSERT INTO candidate (list, candidate_id, form, partition, import_id)"
            " SELECT DISTINCT %s, candidate_id, form, partition, %s FROM staged"
            " ON CONFLICT DO NOTHING",
            (list_name, import_id),
        )
        inserted = cursor.rowcount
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
        counts = cursor.execute(
            "SELECT count(*), count(DISTINCT candidate_id) FROM staged"
        ).fetchone()
        assert counts is not None
        read, distinct = int(counts[0]), int(counts[1])
        cursor.execute(
            "UPDATE candidate_import SET rows_read = %s, rows_inserted = %s, rows_unchanged = %s,"
            " finished_at = %s WHERE id = %s",
            (read, inserted, distinct - inserted, clock.now(), import_id),
        )
    connection.execute("ANALYZE candidate")
    return ImportReport(import_id, read, inserted, distinct - inserted, digest.hexdigest())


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
