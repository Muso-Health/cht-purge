"""Candidate files in Google Cloud Storage: one object, or every object under a prefix.

Needs the optional dependency: pip install 'cht-purge[gcs]'. Authenticates with Application
Default Credentials: on a workstation ``gcloud auth application-default login``, on Google Cloud
the service account the job runs as.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Sequence
from contextlib import contextmanager
from typing import Any, BinaryIO, Protocol, cast

from google.api_core.exceptions import GoogleAPICallError
from google.auth.exceptions import GoogleAuthError
from google.cloud import storage

from cht_purge.application.ports import CandidateFilesError
from cht_purge.domain.candidate_files import CandidateFile

from .candidate_lines import lines_of

SCHEME = "gs://"
DEFAULT_CHUNK_SIZE = 8 << 20
_FAILURES = (GoogleAPICallError, GoogleAuthError)


class _Blob(Protocol):
    name: str
    size: int | None
    md5_hash: str | None
    crc32c: str | None
    generation: int | None

    def open(self, mode: str, *, chunk_size: int) -> BinaryIO: ...


class _Bucket(Protocol):
    def blob(self, name: str, *, generation: int | None) -> _Blob: ...


class _Client(Protocol):
    def list_blobs(self, bucket: str, *, prefix: str) -> Iterable[_Blob]: ...

    def bucket(self, name: str) -> _Bucket: ...


def parse_location(location: str) -> tuple[str, str]:
    """``gs://bucket/name`` as (bucket, name); name is empty for the whole bucket."""
    bucket, _, name = location.removeprefix(SCHEME).partition("/")
    if not location.startswith(SCHEME) or not bucket:
        raise CandidateFilesError(f"{location}: expected gs://bucket/object or gs://bucket/prefix/")
    return bucket, name


def _checksum(blob: _Blob) -> str:
    if blob.md5_hash:
        return f"md5:{blob.md5_hash}"
    return f"crc32c:{blob.crc32c}"


class CloudStorageCandidateFiles:
    """A location naming an object reads that object; any other location is a prefix, read
    recursively, as is a location ending with a slash. Objects named like folders are left out.
    Each object is read in the generation that was listed."""

    def __init__(self, client: Any = None, *, chunk_size: int = DEFAULT_CHUNK_SIZE) -> None:
        self._given = client
        self._chunk_size = chunk_size
        self._generations: dict[str, tuple[str, str, int | None]] = {}

    @property
    def _client(self) -> _Client:
        if self._given is None:
            try:
                self._given = storage.Client()
            except _FAILURES as error:
                raise CandidateFilesError(
                    f"cannot reach Cloud Storage: {error}. On a workstation run "
                    "'gcloud auth application-default login'; on Google Cloud, attach a "
                    "service account that can read the bucket."
                ) from None
        return cast(_Client, self._given)

    def files(self, location: str) -> Sequence[CandidateFile]:
        bucket, name = parse_location(location)
        try:
            blobs = sorted(self._client.list_blobs(bucket, prefix=name), key=lambda b: b.name)
        except _FAILURES as error:
            raise CandidateFilesError(f"gs://{bucket}: cannot list {location}: {error}") from None
        exact = [b for b in blobs if name and b.name == name and not name.endswith("/")]
        if exact:
            chosen = exact
        else:
            folder = f"{name.rstrip('/')}/" if name else ""
            chosen = [b for b in blobs if b.name.startswith(folder) and not b.name.endswith("/")]
        files = []
        for blob in chosen:
            file = CandidateFile(f"{SCHEME}{bucket}/{blob.name}", blob.size or 0, _checksum(blob))
            self._generations[file.location] = (bucket, blob.name, blob.generation)
            files.append(file)
        return files

    @contextmanager
    def lines(self, file: CandidateFile) -> Iterator[Iterable[bytes]]:
        if file.location not in self._generations:
            raise CandidateFilesError(f"{file.location}: not listed; list its location first")
        bucket, name, generation = self._generations[file.location]
        blob = self._client.bucket(bucket).blob(name, generation=generation)
        try:
            stream = blob.open("rb", chunk_size=self._chunk_size)
        except _FAILURES as error:
            raise CandidateFilesError(f"cannot read {file.location}: {error}") from None
        with stream:
            yield self._guarded(stream, file)

    @staticmethod
    def _guarded(stream: BinaryIO, file: CandidateFile) -> Iterator[bytes]:
        try:
            yield from lines_of(stream, file)
        except _FAILURES as error:
            raise CandidateFilesError(
                f"cannot read {file.location} (changed or removed since it was listed?): {error}"
            ) from None
