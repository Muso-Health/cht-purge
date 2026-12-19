"""Lines of a candidate file, decompressed when the name ends in .gz, with read errors
reported as candidate file errors."""

from __future__ import annotations

import gzip
import zlib
from collections.abc import Iterator
from typing import BinaryIO

from cht_purge.application.ports import CandidateFilesError
from cht_purge.domain.candidate_files import CandidateFile


def lines_of(stream: BinaryIO, file: CandidateFile) -> Iterator[bytes]:
    source: BinaryIO | gzip.GzipFile = gzip.GzipFile(fileobj=stream) if file.compressed else stream
    try:
        yield from source
    except (OSError, EOFError, zlib.error) as error:
        raise CandidateFilesError(f"cannot read {file.location}: {error}") from None
