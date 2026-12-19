"""Candidate files: candidate lists as a data warehouse exports them, in CSV or JSON Lines."""

from __future__ import annotations

import csv
import json
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from enum import StrEnum

from .candidates import Candidate
from .identifiers import CandidateId

COMPRESSED_SUFFIX = ".gz"
BYTE_ORDER_MARK = "\ufeff"


class FileFormat(StrEnum):
    CSV = "csv"
    JSON_LINES = "jsonl"

    @classmethod
    def of(cls, location: str) -> FileFormat | None:
        """The format the file name announces, compressed or not; None if it announces none."""
        name = location.rsplit("/", 1)[-1].lower().removesuffix(COMPRESSED_SUFFIX)
        extension = name.rsplit(".", 1)[-1] if "." in name else ""
        return _EXTENSIONS.get(extension)


_EXTENSIONS = {
    "csv": FileFormat.CSV,
    "jsonl": FileFormat.JSON_LINES,
    "ndjson": FileFormat.JSON_LINES,
    "json": FileFormat.JSON_LINES,
}


@dataclass(frozen=True)
class CandidateFields:
    """Which field (JSON) or column (CSV) holds each part of a candidate."""

    id: str = "id"
    form: str = "form"
    partition: str = "partition"

    def __post_init__(self) -> None:
        names = (self.id, self.form, self.partition)
        if not all(names):
            raise ValueError("every field must be named")
        if len(set(names)) != len(names):
            raise ValueError("the id, form and partition fields must be distinct")


@dataclass(frozen=True)
class CandidateFile:
    """``checksum`` identifies the content, as the place holding the file reports it."""

    location: str
    size: int
    checksum: str

    def __post_init__(self) -> None:
        if self.size < 0:
            raise ValueError("a file size cannot be negative")

    @property
    def empty(self) -> bool:
        return self.size == 0

    @property
    def compressed(self) -> bool:
        return self.location.lower().endswith(COMPRESSED_SUFFIX)


class MalformedCandidateError(ValueError):
    def __init__(self, location: str, line: int, reason: str) -> None:
        super().__init__(f"{location} line {line}: {reason}")
        self.location = location
        self.line = line
        self.reason = reason


def read_candidates(
    lines: Iterable[bytes], file_format: FileFormat, fields: CandidateFields, location: str
) -> Iterator[Candidate]:
    """The candidates of a file, one at a time, in file order."""
    text = _decoded(lines, location)
    if file_format is FileFormat.CSV:
        return _csv(text, fields, location)
    return _json_lines(text, fields, location)


def _decoded(lines: Iterable[bytes], location: str) -> Iterator[tuple[int, str]]:
    for number, raw in enumerate(lines, start=1):
        try:
            line = raw.decode("utf-8")
        except UnicodeDecodeError:
            raise MalformedCandidateError(location, number, "not UTF-8") from None
        yield number, line.removeprefix(BYTE_ORDER_MARK) if number == 1 else line


def _json_lines(
    lines: Iterator[tuple[int, str]], fields: CandidateFields, location: str
) -> Iterator[Candidate]:
    for number, line in lines:
        if not line.strip():
            continue
        try:
            value = json.loads(line)
        except ValueError:
            raise MalformedCandidateError(location, number, "not valid JSON") from None
        if not isinstance(value, dict):
            raise MalformedCandidateError(location, number, "not a JSON object")
        try:
            yield _from_json(value, fields)
        except ValueError as error:
            raise MalformedCandidateError(location, number, str(error)) from None


def _from_json(value: dict[str, object], fields: CandidateFields) -> Candidate:
    candidate_id = value.get(fields.id)
    if candidate_id is None:
        raise ValueError(f"no id (field {fields.id})")
    if not isinstance(candidate_id, str):
        raise ValueError(f"id must be a string (field {fields.id})")
    partition = value.get(fields.partition)
    if partition is None:
        raise ValueError(f"no partition (field {fields.partition})")
    if isinstance(partition, bool) or not isinstance(partition, str | int):
        raise ValueError(f"partition must be a string or an integer (field {fields.partition})")
    form = value.get(fields.form)
    if form is not None and not isinstance(form, str):
        raise ValueError(f"form must be a string (field {fields.form})")
    return _candidate(candidate_id, str(partition), form)


def _candidate(candidate_id: str, partition: str, form: str | None) -> Candidate:
    if not candidate_id:
        raise ValueError("empty id")
    if not partition:
        raise ValueError("empty partition")
    return Candidate(CandidateId(candidate_id), partition, form or None)


def _csv(
    lines: Iterator[tuple[int, str]], fields: CandidateFields, location: str
) -> Iterator[Candidate]:
    reader = csv.reader(line for _, line in lines)
    try:
        header = [name.strip() for name in next(reader)]
    except StopIteration:
        raise MalformedCandidateError(location, 1, "no header") from None
    if len(set(header)) != len(header):
        raise MalformedCandidateError(location, 1, f"a column is named more than once: {header}")
    if fields.id not in header or fields.partition not in header:
        raise MalformedCandidateError(
            location,
            reader.line_num,
            f"header must name the columns {fields.id} and {fields.partition}, "
            f"optionally {fields.form}; found {header}",
        )
    id_at, partition_at = header.index(fields.id), header.index(fields.partition)
    form_at = header.index(fields.form) if fields.form in header else None
    for row in reader:
        if not row:
            continue
        if len(row) != len(header):
            raise MalformedCandidateError(
                location,
                reader.line_num,
                f"{len(row)} values, the header has {len(header)}",
            )
        try:
            yield _candidate(
                row[id_at], row[partition_at], row[form_at] if form_at is not None else None
            )
        except ValueError as error:
            raise MalformedCandidateError(location, reader.line_num, str(error)) from None


@dataclass(frozen=True)
class PartitionCount:
    """What one file brought to one partition: ``rows`` read, of which ``new`` candidates added
    to the list and ``known`` distinct candidates it already held."""

    partition: str
    rows: int
    new: int
    known: int

    def __add__(self, other: PartitionCount) -> PartitionCount:
        if other.partition != self.partition:
            raise ValueError("only counts of one partition add up")
        return PartitionCount(
            self.partition, self.rows + other.rows, self.new + other.new, self.known + other.known
        )


@dataclass(frozen=True)
class FileImport:
    """A file loaded into a candidate list. ``earlier`` when an earlier import loaded it and
    this one recognised it."""

    file: CandidateFile
    import_id: int
    sha256: str
    partitions: tuple[PartitionCount, ...]
    earlier: bool = False

    @property
    def rows(self) -> int:
        return sum(p.rows for p in self.partitions)

    @property
    def new(self) -> int:
        return sum(p.new for p in self.partitions)

    @property
    def known(self) -> int:
        return sum(p.known for p in self.partitions)


class ImportResult(StrEnum):
    LOADED = "loaded"
    MATCHED = "matched"
    MISMATCH = "mismatch"
    FAILED = "failed"


@dataclass(frozen=True)
class ImportSummary:
    """An import of every file of a source. ``files`` are the non-empty files loaded now or
    recognised as loaded by an earlier import, in file order; ``expected_rows`` is compared
    with the rows of all of them."""

    source: str
    files: tuple[FileImport, ...]
    listed: int
    empty: int
    expected_rows: int | None = None
    failure: str | None = None

    def __post_init__(self) -> None:
        if self.failure is None and len(self.files) + self.empty != self.listed:
            raise ValueError("listed files must be loaded, recognised or empty")
        if self.expected_rows is not None and self.expected_rows < 0:
            raise ValueError("an expected total cannot be negative")

    @property
    def loaded(self) -> tuple[FileImport, ...]:
        return tuple(f for f in self.files if not f.earlier)

    @property
    def earlier(self) -> tuple[FileImport, ...]:
        return tuple(f for f in self.files if f.earlier)

    @property
    def partitions(self) -> tuple[PartitionCount, ...]:
        totals: dict[str, PartitionCount] = {}
        for count in (c for f in self.files for c in f.partitions):
            totals[count.partition] = (
                totals[count.partition] + count if count.partition in totals else count
            )
        return tuple(totals[p] for p in sorted(totals))

    @property
    def rows(self) -> int:
        return sum(f.rows for f in self.files)

    @property
    def new(self) -> int:
        return sum(f.new for f in self.files)

    @property
    def known(self) -> int:
        return sum(f.known for f in self.files)

    @property
    def loaded_rows(self) -> int:
        return sum(f.rows for f in self.loaded)

    @property
    def loaded_new(self) -> int:
        return sum(f.new for f in self.loaded)

    @property
    def loaded_known(self) -> int:
        return sum(f.known for f in self.loaded)

    @property
    def result(self) -> ImportResult:
        if self.failure is not None:
            return ImportResult.FAILED
        if self.expected_rows is None:
            return ImportResult.LOADED
        return ImportResult.MATCHED if self.rows == self.expected_rows else ImportResult.MISMATCH
