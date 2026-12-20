"""Disk space of the target database and its watched indexes, as the server reports it."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime

from .indexes import DatabaseInfo, IndexState


@dataclass(frozen=True)
class StoredSize:
    """``subject`` is ``database:<name>`` or an index label; ``active_bytes`` is the live data,
    the rest of the file is what a compaction can give back."""

    subject: str
    file_bytes: int | None
    active_bytes: int | None


@dataclass(frozen=True)
class SpaceReading:
    taken_at: datetime
    sizes: tuple[StoredSize, ...]

    @classmethod
    def of(
        cls,
        taken_at: datetime,
        database_name: str,
        database: DatabaseInfo,
        indexes: Iterable[IndexState],
    ) -> SpaceReading:
        return cls(
            taken_at,
            (
                StoredSize(f"database:{database_name}", database.file_bytes, database.active_bytes),
                *(StoredSize(s.index.label, s.size_bytes, s.active_bytes) for s in indexes),
            ),
        )


def _difference(before: int | None, after: int | None) -> int | None:
    return None if before is None or after is None else after - before


@dataclass(frozen=True)
class SizeChange:
    subject: str
    file_before: int | None
    file_after: int | None
    active_before: int | None
    active_after: int | None

    @property
    def file_change(self) -> int | None:
        return _difference(self.file_before, self.file_after)

    @property
    def active_change(self) -> int | None:
        return _difference(self.active_before, self.active_after)


def space_change(start: SpaceReading | None, end: SpaceReading | None) -> tuple[SizeChange, ...]:
    """Every object read at the start or the end, in the order first read."""
    if start is None or end is None:
        return ()
    before = {s.subject: s for s in start.sizes}
    after = {s.subject: s for s in end.sizes}
    subjects = list(dict.fromkeys([*before, *after]))
    missing = StoredSize("", None, None)
    return tuple(
        SizeChange(
            subject,
            before.get(subject, missing).file_bytes,
            after.get(subject, missing).file_bytes,
            before.get(subject, missing).active_bytes,
            after.get(subject, missing).active_bytes,
        )
        for subject in subjects
    )
