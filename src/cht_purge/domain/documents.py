"""A stored document as seen by the domain: every leaf revision, conflicts included."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from .identifiers import DocumentId, Revision


@dataclass(frozen=True)
class Leaf:
    revision: Revision
    deleted: bool
    body: Mapping[str, object]


@dataclass(frozen=True)
class StoredDocument:
    id: DocumentId
    leaves: tuple[Leaf, ...]

    def __post_init__(self) -> None:
        if not self.leaves:
            raise ValueError(f"document {self.id!r} must have at least one leaf revision")

    @property
    def revisions(self) -> tuple[Revision, ...]:
        return tuple(leaf.revision for leaf in self.leaves)

    @property
    def live_leaves(self) -> tuple[Leaf, ...]:
        return tuple(leaf for leaf in self.leaves if not leaf.deleted)

    @property
    def is_deleted(self) -> bool:
        return not self.live_leaves
