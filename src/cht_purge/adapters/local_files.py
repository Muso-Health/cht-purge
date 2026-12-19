"""Candidate files on a local disk: one file, or a folder read recursively."""

from __future__ import annotations

import hashlib
from collections.abc import Iterable, Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path

from cht_purge.application.ports import CandidateFilesError
from cht_purge.domain.candidate_files import CandidateFile

from .candidate_lines import lines_of

CHUNK = 1 << 20


class LocalCandidateFiles:
    """Hidden files and folders (names starting with a dot) are left out of a folder."""

    def files(self, location: str) -> Sequence[CandidateFile]:
        root = Path(location)
        if root.is_file():
            paths = [root]
        elif root.is_dir():
            paths = sorted(
                path
                for path in root.rglob("*")
                if path.is_file()
                and not any(part.startswith(".") for part in path.relative_to(root).parts)
            )
        else:
            raise CandidateFilesError(f"{location}: no such file or folder")
        return [self._file(path) for path in paths]

    @staticmethod
    def _file(path: Path) -> CandidateFile:
        digest = hashlib.sha256()
        try:
            with path.open("rb") as handle:
                while chunk := handle.read(CHUNK):
                    digest.update(chunk)
            size = path.stat().st_size
        except OSError as error:
            raise CandidateFilesError(f"cannot read {path}: {error.strerror}") from None
        return CandidateFile(str(path), size, f"sha256:{digest.hexdigest()}")

    @contextmanager
    def lines(self, file: CandidateFile) -> Iterator[Iterable[bytes]]:
        try:
            handle = Path(file.location).open("rb")  # noqa: SIM115
        except OSError as error:
            raise CandidateFilesError(f"cannot read {file.location}: {error.strerror}") from None
        with handle:
            yield lines_of(handle, file)
