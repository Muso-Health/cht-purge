"""Batch sizing, selection of documents to purge, and verification of a purge response."""

from __future__ import annotations

from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum

from .documents import StoredDocument
from .eligibility import EligibilityPolicy
from .identifiers import CandidateId, DocumentId, DocumentIdTemplate, Revision, is_reserved

MAX_BATCH_SIZE = 1000

PurgeRequest = Mapping[DocumentId, tuple[Revision, ...]]


@dataclass(frozen=True)
class PurgeLimits:
    """What the server accepts in one purge request ([purge] max_document_id_number and
    max_revisions_number in CouchDB); ``None`` where it could not be read."""

    max_document_ids: int | None = None
    max_revisions: int | None = None

    def __post_init__(self) -> None:
        if any(v is not None and v < 1 for v in (self.max_document_ids, self.max_revisions)):
            raise ValueError("purge limits must be positive")

    def refuses(self, batch_size: int) -> str | None:
        """Why a batch of this size cannot be purged in one request, if it cannot."""
        if self.max_document_ids is None or batch_size <= self.max_document_ids:
            return None
        return (
            f"batch size {batch_size} exceeds the {self.max_document_ids} document ids the server "
            "accepts in one purge request ([purge] max_document_id_number); lower the batch size "
            "or raise the server limit"
        )

    def split(self, request: PurgeRequest) -> tuple[PurgeRequest, ...]:
        """The request in order, cut into the fewest consecutive parts within the limits."""
        parts: list[dict[DocumentId, tuple[Revision, ...]]] = []
        part: dict[DocumentId, tuple[Revision, ...]] = {}
        revisions = 0
        for document_id, leaves in request.items():
            full_ids = self.max_document_ids is not None and len(part) >= self.max_document_ids
            full_revisions = (
                self.max_revisions is not None
                and bool(part)
                and revisions + len(leaves) > self.max_revisions
            )
            if full_ids or full_revisions:
                parts.append(part)
                part, revisions = {}, 0
            part[document_id] = leaves
            revisions += len(leaves)
        if part:
            parts.append(part)
        return tuple(parts)


COUCHDB_PURGE_DEFAULTS = PurgeLimits(max_document_ids=100, max_revisions=1000)
UNKNOWN_PURGE_LIMITS = PurgeLimits()


@dataclass(frozen=True)
class BatchSize:
    value: int

    def __post_init__(self) -> None:
        if not 1 <= self.value <= MAX_BATCH_SIZE:
            raise ValueError(f"batch size must be between 1 and {MAX_BATCH_SIZE}, got {self.value}")


class DiscardKind(StrEnum):
    MISSING = "missing"
    DELETED = "deleted"
    INELIGIBLE = "ineligible"
    DUPLICATE = "duplicate"
    RESERVED = "reserved"
    BLOCKED = "blocked"
    PREREQUISITE_SKIPPED = "prerequisite_skipped"


@dataclass(frozen=True)
class Discarded:
    candidate_id: CandidateId
    document_id: DocumentId
    kind: DiscardKind
    detail: str = ""


@dataclass(frozen=True)
class Selection:
    to_purge: tuple[StoredDocument, ...]
    discarded: tuple[Discarded, ...]

    def purge_request(self) -> dict[DocumentId, tuple[Revision, ...]]:
        return {document.id: document.revisions for document in self.to_purge}


def select_for_purge(
    candidates: Iterable[CandidateId],
    template: DocumentIdTemplate,
    fetched: Mapping[DocumentId, StoredDocument | None],
    policy: EligibilityPolicy,
    blocked: Collection[CandidateId] = frozenset(),
    skipped_by: str | None = None,
    prerequisite_skipped: Collection[CandidateId] = frozenset(),
) -> Selection:
    kept: list[StoredDocument] = []
    discarded: list[Discarded] = []
    seen: set[DocumentId] = set()
    for candidate in candidates:
        document_id = template.render(candidate)
        if document_id in seen:
            discarded.append(Discarded(candidate, document_id, DiscardKind.DUPLICATE))
            continue
        seen.add(document_id)
        if candidate in prerequisite_skipped:
            detail = f"document skipped by target {skipped_by!r}"
            discarded.append(
                Discarded(candidate, document_id, DiscardKind.PREREQUISITE_SKIPPED, detail)
            )
            continue
        if candidate in blocked:
            discarded.append(
                Discarded(candidate, document_id, DiscardKind.BLOCKED, "required target not done")
            )
            continue
        if is_reserved(document_id):
            discarded.append(
                Discarded(candidate, document_id, DiscardKind.RESERVED, "reserved document id")
            )
            continue
        document = fetched.get(document_id)
        if document is None:
            discarded.append(Discarded(candidate, document_id, DiscardKind.MISSING))
        elif document.is_deleted:
            discarded.append(Discarded(candidate, document_id, DiscardKind.DELETED))
        else:
            verdict = policy.evaluate(document)
            if verdict.eligible:
                kept.append(document)
            else:
                discarded.append(
                    Discarded(candidate, document_id, DiscardKind.INELIGIBLE, verdict.reason or "")
                )
    return Selection(tuple(kept), tuple(discarded))


class PurgeStatus(StrEnum):
    COMPLETED = "completed"
    PARTIAL = "partial"
    FAILED = "failed"
    NOTHING_TO_PURGE = "nothing_to_purge"
    SKIPPED_DRY_RUN = "skipped_dry_run"
    NOT_ATTEMPTED = "not_attempted"


@dataclass(frozen=True)
class PurgeVerification:
    status: PurgeStatus
    purged: tuple[DocumentId, ...]
    not_purged: tuple[DocumentId, ...]


def verify_purge(requested: PurgeRequest, purged: PurgeRequest) -> PurgeVerification:
    """Every requested id must come back with every requested revision."""
    done: list[DocumentId] = []
    missing: list[DocumentId] = []
    for document_id, revisions in requested.items():
        confirmed = set(purged.get(document_id, ()))
        (done if set(revisions) <= confirmed else missing).append(document_id)
    status = PurgeStatus.COMPLETED if not missing else PurgeStatus.PARTIAL
    return PurgeVerification(status, tuple(done), tuple(missing))
