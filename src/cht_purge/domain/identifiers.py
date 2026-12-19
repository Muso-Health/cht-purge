"""Identifiers and value objects shared across the domain."""

from __future__ import annotations

import re
import string
from dataclasses import dataclass
from typing import NewType

CandidateId = NewType("CandidateId", str)
DocumentId = NewType("DocumentId", str)
Revision = NewType("Revision", str)

PLACEHOLDER = "candidate_id"


def is_reserved(document_id: str) -> bool:
    """Ids starting with ``_`` (design and local documents) are never purged."""
    return document_id.startswith("_")


@dataclass(frozen=True)
class DocumentIdTemplate:
    """Maps a candidate id to the id of the document to purge, e.g. ``{candidate_id}-info``."""

    template: str

    def __post_init__(self) -> None:
        try:
            fields = [
                name
                for _, name, _, _ in string.Formatter().parse(self.template)
                if name is not None
            ]
        except ValueError as error:
            raise ValueError(f"invalid document id template {self.template!r}: {error}") from error
        if fields != [PLACEHOLDER]:
            raise ValueError(
                f"document id template {self.template!r} must contain "
                f"{{{PLACEHOLDER}}} exactly once and no other placeholder"
            )

    def render(self, candidate: CandidateId) -> DocumentId:
        return DocumentId(self.template.format_map({PLACEHOLDER: candidate}))


_SEQUENCE = re.compile(r"^(\d+)(?:-.+)?$")


@dataclass(frozen=True)
class SequenceNumber:
    """A CouchDB sequence: an integer, or ``<number>-<opaque>`` on a cluster."""

    number: int
    raw: str

    @classmethod
    def parse(cls, value: object) -> SequenceNumber:
        if isinstance(value, bool):
            raise ValueError(f"invalid sequence {value!r}")
        if isinstance(value, int) and value >= 0:
            return cls(value, str(value))
        if isinstance(value, str):
            match = _SEQUENCE.match(value)
            if match:
                return cls(int(match.group(1)), value)
        raise ValueError(f"invalid sequence {value!r}")
