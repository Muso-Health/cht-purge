"""Purge targets: a database and a document id template, optionally after another target."""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass

from .candidates import Candidate
from .identifiers import CandidateId, DocumentIdTemplate
from .outcomes import SATISFIES_PREREQUISITE

_SAFE_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")


@dataclass(frozen=True)
class Target:
    """Where a candidate's document lives. ``requires`` names the target that must go first."""

    name: str
    database: str
    document_id_template: DocumentIdTemplate
    requires: str | None = None

    def __post_init__(self) -> None:
        if not _SAFE_NAME.match(self.name):
            raise ValueError(f"target name {self.name!r} must be letters, digits, '.', '_' or '-'")
        if not self.database:
            raise ValueError(f"target {self.name!r} needs a database")
        if self.requires == self.name:
            raise ValueError(f"target {self.name!r} cannot require itself")


def blocked_candidates(target: Target, candidates: Iterable[Candidate]) -> frozenset[CandidateId]:
    """Candidates whose own document is not yet purged or absent."""
    if target.requires is None:
        return frozenset()
    return frozenset(c.id for c in candidates if c.prerequisite not in SATISFIES_PREREQUISITE)
