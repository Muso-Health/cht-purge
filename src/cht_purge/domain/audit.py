"""The append-only audit record written for every batch."""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass, field
from datetime import datetime

from .batch import Discarded, PurgeStatus
from .compaction import CompactionSighting
from .health import HealthSnapshot
from .identifiers import CandidateId, DocumentId
from .indexes import DatabaseInfo, ForcedUpdateResult, WatchedIndex
from .pace import Pace, PaceOverride
from .retry import Retry
from .run_mode import RunMode
from .schedule import WindowSpan
from .space import SpaceReading
from .stop import Stop
from .timing import PhaseTimes, RunTiming


@dataclass(frozen=True)
class PurgeOutcome:
    status: PurgeStatus
    http_status: int | None
    latency_ms: float | None
    detail: str


@dataclass(frozen=True)
class IndexCatchUp:
    index: WatchedIndex
    caught_up: bool
    seconds: float | None
    pending_changes: int
    purge_seq_behind: int
    initial_pending_changes: int | None = None
    initial_purge_seq_behind: int | None = None
    """How far behind the first observation of the wait found it; ``None`` in older records."""
    forced_attempts: int = 0
    """Forced updates asked for in this batch, in the waits before and after the purge."""
    forced_seconds: float = 0.0
    forced_result: ForcedUpdateResult | None = None
    """What the last one came to."""
    forced_detail: str = ""

    def following(self, earlier: IndexCatchUp) -> IndexCatchUp:
        """This wait, with the forced updates of the batch's ``earlier`` wait added."""
        last = self if self.forced_attempts else earlier
        return dataclasses.replace(
            self,
            forced_attempts=earlier.forced_attempts + self.forced_attempts,
            forced_seconds=earlier.forced_seconds + self.forced_seconds,
            forced_result=last.forced_result,
            forced_detail=last.forced_detail,
        )


@dataclass(frozen=True)
class BatchRecord:
    """``consumed`` is how many candidates of the partition this batch has finished with.

    It is the number requested when the purge step completed (or was skipped in a dry run),
    and zero when the batch stopped before or during the purge, so a rerun retries them.
    """

    run_id: str
    mode: RunMode
    partition: str
    batch_number: int
    offset: int | None
    consumed: int
    started_at: datetime
    finished_at: datetime
    source_fingerprint: str
    requested: tuple[CandidateId, ...]
    purged: tuple[DocumentId, ...]
    discarded: tuple[Discarded, ...]
    purge: PurgeOutcome
    database_before: DatabaseInfo | None
    database_after: DatabaseInfo | None
    catch_up: tuple[IndexCatchUp, ...]
    health: HealthSnapshot | None
    stop: Stop | None
    window: str | None = None
    fetch_seconds: float | None = None
    retries: tuple[Retry, ...] = ()
    duration_seconds: float | None = None
    """From the start of the batch until its record was made, pause excluded."""
    phases: PhaseTimes = field(default_factory=PhaseTimes)
    pace: Pace | None = None
    """The batch size, pause and fetch concurrency this batch ran with."""

    def __post_init__(self) -> None:
        if not 0 <= self.consumed <= len(self.requested):
            raise ValueError("consumed must be between 0 and the number of requested candidates")
        if self.finished_at < self.started_at:
            raise ValueError("a batch cannot finish before it starts")


@dataclass(frozen=True)
class RunRecord:
    """One invocation of the tool against one target; open until ``finished_at`` is set."""

    run_id: str
    target: str
    mode: RunMode
    max_batches: int | None
    started_at: datetime
    source_fingerprint: str
    finished_at: datetime | None = None
    stop: Stop | None = None
    batches: int = 0
    window_outlook: WindowSpan | None = None
    """The operating window open when this was recorded, or else the next one."""
    retries: int = 0
    purged: int = 0
    timing: RunTiming | None = None
    compactions: tuple[CompactionSighting, ...] = ()
    """Compactions of the target database seen during the run."""
    space_start: SpaceReading | None = None
    space_end: SpaceReading | None = None
    """Sizes of the database and its watched indexes when the run started and ended."""
    paces: tuple[Pace, ...] = ()
    """Every pace the run's batches used, in the order first used."""
    pace_override: PaceOverride | None = None
    """Pace values given for this run only, if any."""
