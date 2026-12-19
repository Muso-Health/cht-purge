"""Import candidate files into a candidate list."""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field

from cht_purge.application.ports import (
    CandidateFiles,
    CandidateFilesError,
    CandidateLoader,
)
from cht_purge.domain.candidate_files import (
    CandidateFields,
    CandidateFile,
    FileFormat,
    FileImport,
    read_candidates,
)
from cht_purge.domain.candidates import Candidate

SHOWN = 5


@dataclass(frozen=True)
class ImportRequest:
    """``file_format`` None: each file's name says its format."""

    list_name: str
    source: str
    fields: CandidateFields = field(default_factory=CandidateFields)
    file_format: FileFormat | None = None


class _Reading:
    def __init__(
        self, lines: Iterable[bytes], file_format: FileFormat, fields: CandidateFields, at: str
    ) -> None:
        self._digest = hashlib.sha256()
        self._candidates = read_candidates(self._hashed(lines), file_format, fields, at)

    def _hashed(self, lines: Iterable[bytes]) -> Iterator[bytes]:
        for line in lines:
            self._digest.update(line)
            yield line

    def __iter__(self) -> Iterator[Candidate]:
        return self._candidates

    @property
    def sha256(self) -> str:
        return self._digest.hexdigest()


class ImportCandidates:
    """Loads every file of a source into a list, one file at a time, each in one transaction."""

    def __init__(self, files: CandidateFiles, loader: CandidateLoader) -> None:
        self._files = files
        self._loader = loader

    def execute(
        self, request: ImportRequest, on_file: Callable[[FileImport], None] = lambda _: None
    ) -> tuple[FileImport, ...]:
        files = self._files.files(request.source)
        if not files:
            raise CandidateFilesError(f"no candidate file at {request.source}")
        formats = self._formats(files, request.file_format)
        loaded: list[FileImport] = []
        for file in files:
            if file.empty:
                continue
            imported = self._load(request, file, formats[file.location])
            loaded.append(imported)
            on_file(imported)
        return tuple(loaded)

    @staticmethod
    def _formats(files: Iterable[CandidateFile], given: FileFormat | None) -> dict[str, FileFormat]:
        formats = {f.location: given or FileFormat.of(f.location) for f in files}
        unknown = [location for location, known in formats.items() if known is None]
        if unknown:
            shown = ", ".join(unknown[:SHOWN]) + (" ..." if len(unknown) > SHOWN else "")
            raise CandidateFilesError(
                f"cannot tell the format of {shown}: name it in candidates.import.format"
            )
        return {location: known for location, known in formats.items() if known is not None}

    def _load(
        self, request: ImportRequest, file: CandidateFile, file_format: FileFormat
    ) -> FileImport:
        @contextmanager
        def read() -> Iterator[_Reading]:
            with self._files.lines(file) as lines:
                yield _Reading(lines, file_format, request.fields, file.location)

        return self._loader.load(request.list_name, file, read)
