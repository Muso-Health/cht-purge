"""Verification passes: confirming that purged candidates are still absent from the database.

A document can come back after a purge when a device that still holds a copy uploads it again.
A pass walks the purged candidates of a scope in (partition, candidate id) order, checks whether
each document exists, and keeps a cursor, so an interrupted pass resumes where it stopped.
"""

from __future__ import annotations

import dataclasses
import hashlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

from .audit import BatchRecord
from .candidates import Candidate, CandidateCursor
from .health import HealthSnapshot
from .identifiers import CandidateId, DocumentId, DocumentIdTemplate, Revision
from .retry import Retry
from .run_mode import RunMode
from .stop import Stop

MAX_CHECK_SIZE = 1000


@dataclass(frozen=True)
class SampleSpec:
    """A sample of about ``size`` candidates, or of ``percent`` of them."""

    percent: float | None = None
    size: int | None = None

    def __post_init__(self) -> None:
        if (self.percent is None) == (self.size is None):
            raise ValueError("a sample is either a size or a percentage")
        if self.percent is not None and not 0 < self.percent <= 100:
            raise ValueError("a sample percentage must be greater than 0 and at most 100")
        if self.size is not None and self.size < 1:
            raise ValueError("a sample size must be at least 1")

    @property
    def key(self) -> str:
        return f"percent:{self.percent:g}" if self.percent is not None else f"size:{self.size}"


@dataclass(frozen=True)
class VerificationScope:
    """Which purged candidates a pass checks. Empty ``partitions`` means every partition;
    ``purged_after`` is inclusive and ``purged_before`` exclusive."""

    partitions: tuple[str, ...] = ()
    purged_after: datetime | None = None
    purged_before: datetime | None = None
    sample: SampleSpec | None = None

    def __post_init__(self) -> None:
        if any(not p for p in self.partitions):
            raise ValueError("a partition name must not be empty")
        object.__setattr__(self, "partitions", tuple(sorted(set(self.partitions))))
        for name in ("purged_after", "purged_before"):
            moment = getattr(self, name)
            if moment is None:
                continue
            if moment.tzinfo is None:
                raise ValueError("scope times need a time zone")
            object.__setattr__(self, name, moment.astimezone(UTC))
        if (
            self.purged_after is not None
            and self.purged_before is not None
            and self.purged_after >= self.purged_before
        ):
            raise ValueError("purged_after must be before purged_before")

    @property
    def everything(self) -> bool:
        return self == VerificationScope()

    @property
    def key(self) -> str:
        """Identifies the scope: a pass resumes only a pass of the same key."""
        partitions = ",".join(self.partitions) or "*"
        after = self.purged_after.isoformat() if self.purged_after else "*"
        before = self.purged_before.isoformat() if self.purged_before else "*"
        sample = self.sample.key if self.sample else "all"
        return f"partitions={partitions};after={after};before={before};sample={sample}"

    def covers(self, partition: str, purged_at: datetime) -> bool:
        if self.partitions and partition not in self.partitions:
            return False
        if self.purged_after is not None and purged_at < self.purged_after:
            return False
        return self.purged_before is None or purged_at < self.purged_before


@dataclass(frozen=True)
class Sampling:
    """The sampling rule of one pass: a candidate is in the sample when its sample key, derived
    from the candidate id and ``seed``, falls below ``fraction``. ``limit`` caps a sized sample."""

    fraction: float
    seed: int
    limit: int | None

    def __post_init__(self) -> None:
        if not 0 < self.fraction <= 1:
            raise ValueError("a sampling fraction must be greater than 0 and at most 1")


def resolve_sampling(scope: VerificationScope, population: int, seed: int) -> Sampling | None:
    """``population`` is the number of purged candidates in the scope's partitions."""
    sample = scope.sample
    if sample is None:
        return None
    if sample.percent is not None:
        return Sampling(sample.percent / 100, seed, None)
    assert sample.size is not None
    fraction = 1.0 if population <= sample.size else sample.size / population
    return Sampling(fraction, seed, sample.size)


@dataclass(frozen=True)
class CheckSlice:
    """Purged candidates of one partition to check, and the position just after them."""

    candidates: tuple[Candidate, ...]
    cursor: CandidateCursor

    def __post_init__(self) -> None:
        if not 1 <= len(self.candidates) <= MAX_CHECK_SIZE:
            raise ValueError(f"a check slice holds between 1 and {MAX_CHECK_SIZE} candidates")
        if len({c.partition for c in self.candidates}) != 1:
            raise ValueError("a check slice holds candidates of one partition only")

    @property
    def partition(self) -> str:
        return self.candidates[0].partition


@dataclass(frozen=True)
class Presence:
    """A document found in the database: its current revision, and whether it is deleted."""

    revision: Revision
    deleted: bool


class FindingStatus(StrEnum):
    ABSENT = "absent"
    REAPPEARED = "reappeared"


@dataclass(frozen=True)
class Finding:
    candidate_id: CandidateId
    partition: str
    document_id: DocumentId
    status: FindingStatus
    revision: Revision | None
    deleted: bool
    checked_at: datetime

    def __post_init__(self) -> None:
        if (self.status is FindingStatus.REAPPEARED) != (self.revision is not None):
            raise ValueError("a reappeared document, and only one, has a revision")


def check_presence(
    candidates: Sequence[Candidate],
    template: DocumentIdTemplate,
    presence: Mapping[DocumentId, Presence | None],
    at: datetime,
) -> tuple[Finding, ...]:
    findings: list[Finding] = []
    for candidate in candidates:
        document_id = template.render(candidate.id)
        if document_id not in presence:
            raise ValueError(f"presence of {document_id} was not reported")
        found = presence[document_id]
        if found is None:
            findings.append(
                Finding(
                    candidate.id,
                    candidate.partition,
                    document_id,
                    FindingStatus.ABSENT,
                    None,
                    False,
                    at,
                )
            )
        else:
            findings.append(
                Finding(
                    candidate.id,
                    candidate.partition,
                    document_id,
                    FindingStatus.REAPPEARED,
                    found.revision,
                    found.deleted,
                    at,
                )
            )
    return tuple(findings)


class RepairStatus(StrEnum):
    REPAIRED = "repaired"
    LEFT_ALONE = "left_alone"


@dataclass(frozen=True)
class Repair:
    candidate_id: CandidateId
    status: RepairStatus
    detail: str
    at: datetime


def repairs_of(
    record: BatchRecord, template: DocumentIdTemplate, at: datetime
) -> tuple[Repair, ...]:
    """What an executed repair batch did to each reappeared candidate. A candidate neither purged
    nor discarded (a partial purge) gets no repair: it stays open."""
    if record.mode is not RunMode.EXECUTE:
        return ()
    purged = set(record.purged)
    discarded = {d.candidate_id: d for d in record.discarded}
    repairs: list[Repair] = []
    for candidate in dict.fromkeys(record.requested):
        if template.render(candidate) in purged:
            repairs.append(Repair(candidate, RepairStatus.REPAIRED, "", at))
        elif candidate in discarded:
            item = discarded[candidate]
            detail = f"{item.kind.value}: {item.detail}" if item.detail else item.kind.value
            repairs.append(Repair(candidate, RepairStatus.LEFT_ALONE, detail, at))
    return tuple(repairs)


@dataclass(frozen=True)
class VerificationPass:
    """One pass over a scope, possibly spread over several runs."""

    pass_id: str
    target: str
    scope: VerificationScope
    sampling: Sampling | None
    started_at: datetime
    cursor: CandidateCursor | None = None
    checked: int = 0
    reappeared: int = 0
    repaired: int = 0
    left_alone: int = 0
    finished_at: datetime | None = None
    check_method: str | None = None

    @staticmethod
    def seed_for(pass_id: str) -> int:
        return int.from_bytes(hashlib.sha256(pass_id.encode()).digest()[:4], "big") >> 1

    def replace(self, **changes: object) -> VerificationPass:
        return dataclasses.replace(self, **changes)  # type: ignore[arg-type]

    @property
    def complete(self) -> bool:
        return self.finished_at is not None

    @property
    def absent(self) -> int:
        return self.checked - self.reappeared

    @property
    def open_reappeared(self) -> int:
        """Reappeared documents neither purged again nor knowingly left alone."""
        return self.reappeared - self.repaired - self.left_alone

    @property
    def sample_exhausted(self) -> bool:
        limit = self.sampling.limit if self.sampling else None
        return limit is not None and self.checked >= limit

    def remaining(self, check_size: int) -> int:
        """How many candidates the next check may take."""
        limit = self.sampling.limit if self.sampling else None
        return check_size if limit is None else max(0, min(check_size, limit - self.checked))

    def advance(
        self, findings: Sequence[Finding], cursor: CandidateCursor, method: str
    ) -> VerificationPass:
        if self.complete:
            raise ValueError("the pass is complete")
        reappeared = sum(1 for f in findings if f.status is FindingStatus.REAPPEARED)
        return self.replace(
            cursor=cursor,
            checked=self.checked + len(findings),
            reappeared=self.reappeared + reappeared,
            check_method=method,
        )

    def apply_repairs(self, repairs: Sequence[Repair]) -> VerificationPass:
        repaired = sum(1 for r in repairs if r.status is RepairStatus.REPAIRED)
        return self.replace(
            repaired=self.repaired + repaired,
            left_alone=self.left_alone + len(repairs) - repaired,
        )

    def finish(self, at: datetime) -> VerificationPass:
        return self.replace(finished_at=at)


@dataclass(frozen=True)
class VerificationBatch:
    """One check of a slice: ``after`` is the pass cursor before it, ``cursor`` after it."""

    pass_id: str
    run_id: str
    partition: str
    after: CandidateCursor | None
    cursor: CandidateCursor
    findings: tuple[Finding, ...]
    started_at: datetime
    finished_at: datetime
    check_seconds: float
    check_method: str
    health: HealthSnapshot | None
    stop: Stop | None
    repairs: tuple[Repair, ...] = ()
    retries: tuple[Retry, ...] = ()

    @property
    def reappeared(self) -> tuple[Finding, ...]:
        return tuple(f for f in self.findings if f.status is FindingStatus.REAPPEARED)


@dataclass(frozen=True)
class VerificationRun:
    """One execution of the verify command. ``repair`` is the mode of repairs, if any."""

    run_id: str
    pass_id: str
    target: str
    repair: RunMode | None
    started_at: datetime
    finished_at: datetime | None = None
    stop: Stop | None = None
    checked: int = 0
    reappeared: int = 0
    repaired: int = 0
