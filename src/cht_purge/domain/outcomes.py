"""The outcome of a candidate for one target, recorded once its purge result is verified."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING

from .batch import Discarded, DiscardKind
from .identifiers import CandidateId, DocumentId
from .outcome_status import OutcomeStatus

if TYPE_CHECKING:
    from .targets import Target

__all__ = ["SATISFIES_PREREQUISITE", "Outcome", "OutcomeStatus", "outcomes_for"]

SATISFIES_PREREQUISITE = frozenset({OutcomeStatus.PURGED, OutcomeStatus.ABSENT})

_STATUS_OF_DISCARD = {
    DiscardKind.MISSING: OutcomeStatus.ABSENT,
    DiscardKind.DELETED: OutcomeStatus.ABSENT,
    DiscardKind.INELIGIBLE: OutcomeStatus.SKIPPED,
    DiscardKind.RESERVED: OutcomeStatus.SKIPPED,
    DiscardKind.PREREQUISITE_SKIPPED: OutcomeStatus.SKIPPED,
}


@dataclass(frozen=True)
class Outcome:
    candidate_id: CandidateId
    target: str
    status: OutcomeStatus
    reason: str
    run_id: str
    batch_number: int
    recorded_at: datetime

    def __post_init__(self) -> None:
        if self.status is OutcomeStatus.PENDING:
            raise ValueError("an outcome is recorded only once the candidate is no longer pending")


def outcomes_for(
    *,
    target: Target,
    requested: Iterable[CandidateId],
    purged: Iterable[DocumentId],
    discarded: Iterable[Discarded],
    run_id: str,
    batch_number: int,
    at: datetime,
) -> tuple[Outcome, ...]:
    """Purged documents and settled discards get an outcome; anything else stays pending."""
    confirmed = set(purged)
    from_discards: dict[CandidateId, tuple[OutcomeStatus, str]] = {}
    for item in discarded:
        status = _STATUS_OF_DISCARD.get(item.kind)
        if status is not None:
            from_discards.setdefault(item.candidate_id, (status, item.detail or item.kind.value))
    outcomes: list[Outcome] = []
    for candidate in dict.fromkeys(requested):
        if target.document_id_template.render(candidate) in confirmed:
            status, reason = OutcomeStatus.PURGED, ""
        elif candidate in from_discards:
            status, reason = from_discards[candidate]
        else:
            continue
        outcomes.append(Outcome(candidate, target.name, status, reason, run_id, batch_number, at))
    return tuple(outcomes)
