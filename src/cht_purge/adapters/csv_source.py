"""Candidates from a CSV file, read lazily so that lists of tens of millions of ids fit in memory.

One record per line. Rows of a partition must be contiguous; partitions keep file order.
"""

from __future__ import annotations

import csv
import hashlib
import json
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import BinaryIO

from cht_purge.application.ports import UnexpectedResponseError
from cht_purge.domain.identifiers import CandidateId
from cht_purge.domain.run import Partition

DEFAULT_PARTITION = "all"


class CandidateFileError(Exception):
    """The candidate file cannot be used as configured."""


@dataclass
class _PartitionIndex:
    key: str
    size: int = 0
    checkpoints: list[int] = field(default_factory=list)


class CsvCandidateSource:
    def __init__(
        self,
        path: Path,
        *,
        id_column: str,
        partition_column: str | None,
        delimiter: str = ",",
        index_stride: int = 1000,
    ) -> None:
        if index_stride < 1:
            raise ValueError("index_stride must be at least 1")
        self._path = path
        self._id_column = id_column
        self._partition_column = partition_column
        self._delimiter = delimiter
        self._stride = index_stride
        self._index: dict[str, _PartitionIndex] = {}
        self._width = 0
        self._id_position = 0
        self._partition_position: int | None = None
        self._fingerprint = ""
        self._stamp = (0, 0)
        self._scan()

    def fingerprint(self) -> str:
        return self._fingerprint

    def partitions(self) -> tuple[Partition, ...]:
        return tuple(Partition(p.key, p.size) for p in self._index.values())

    def candidates(self, partition: str, offset: int, limit: int) -> tuple[CandidateId, ...]:
        self._ensure_unchanged()
        index = self._index.get(partition)
        if index is None or offset >= index.size or limit < 1:
            return ()
        checkpoint = offset // self._stride
        to_skip = offset - checkpoint * self._stride
        wanted = min(limit, index.size - offset)
        result: list[CandidateId] = []
        with self._path.open("rb") as handle:
            handle.seek(index.checkpoints[checkpoint])
            for line in _records(handle):
                if to_skip:
                    to_skip -= 1
                    continue
                result.append(CandidateId(self._parse(line, 0)[self._id_position]))
                if len(result) == wanted:
                    break
        return tuple(result)

    def _scan(self) -> None:
        digest = hashlib.sha256()
        settings = [self._id_column, self._partition_column, self._delimiter]
        digest.update(json.dumps(settings).encode())
        try:
            handle = self._path.open("rb")
        except OSError as error:
            raise CandidateFileError(f"cannot read candidate file {self._path}: {error}") from error
        with handle:
            header_line = handle.readline()
            digest.update(header_line)
            self._read_header(header_line)
            current: _PartitionIndex | None = None
            line_number = 1
            while True:
                position = handle.tell()
                raw = handle.readline()
                if not raw:
                    break
                line_number += 1
                digest.update(raw)
                try:
                    line = raw.decode("utf-8").strip()
                except UnicodeDecodeError as error:
                    raise CandidateFileError(f"line {line_number}: not UTF-8: {error}") from error
                if not line:
                    continue
                fields = self._parse(line, line_number)
                candidate = fields[self._id_position]
                if not candidate:
                    raise CandidateFileError(f"line {line_number}: empty {self._id_column!r}")
                key = self._partition_key(fields)
                if current is None or key != current.key:
                    if key in self._index:
                        raise CandidateFileError(
                            f"line {line_number}: partition {key!r} appears again; rows of a "
                            "partition must be contiguous (sort the file by partition)"
                        )
                    current = self._index.setdefault(key, _PartitionIndex(key))
                if current.size % self._stride == 0:
                    current.checkpoints.append(position)
                current.size += 1
        self._fingerprint = "sha256:" + digest.hexdigest()
        self._stamp = self._file_stamp()

    def _read_header(self, header_line: bytes) -> None:
        header_text = header_line.decode("utf-8-sig").strip()
        if not header_text:
            raise CandidateFileError(f"candidate file {self._path} has no header row")
        columns = self._parse(header_text, 1)
        self._width = len(columns)
        self._id_position = self._column(columns, self._id_column)
        if self._partition_column is not None:
            self._partition_position = self._column(columns, self._partition_column)

    def _column(self, columns: list[str], name: str) -> int:
        if name not in columns:
            raise CandidateFileError(f"candidate file has no column {name!r} (found {columns})")
        return columns.index(name)

    def _parse(self, line: str, line_number: int) -> list[str]:
        rows = list(csv.reader([line], delimiter=self._delimiter))
        fields = [value.strip() for value in rows[0]] if rows else []
        if self._width and len(fields) != self._width:
            raise CandidateFileError(
                f"line {line_number}: expected {self._width} fields, got {len(fields)}"
            )
        return fields

    def _partition_key(self, fields: list[str]) -> str:
        if self._partition_position is None:
            return DEFAULT_PARTITION
        return fields[self._partition_position]

    def _file_stamp(self) -> tuple[int, int]:
        stat = self._path.stat()
        return stat.st_size, stat.st_mtime_ns

    def _ensure_unchanged(self) -> None:
        try:
            stamp = self._file_stamp()
        except OSError as error:
            raise UnexpectedResponseError(f"candidate file unavailable: {error}") from error
        if stamp != self._stamp:
            raise UnexpectedResponseError(
                f"candidate file {self._path} changed since it was loaded"
            )


def _records(handle: BinaryIO) -> Iterator[str]:
    """Non-blank decoded lines from the current position."""
    for raw in iter(handle.readline, b""):
        line = raw.decode("utf-8").strip()
        if line:
            yield line
