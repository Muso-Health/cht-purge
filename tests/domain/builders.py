from datetime import UTC, datetime, timedelta

from cht_purge.domain.audit import BatchRecord, PurgeOutcome
from cht_purge.domain.batch import Discarded, PurgeStatus
from cht_purge.domain.identifiers import CandidateId, DocumentId
from cht_purge.domain.run import RunMode
from cht_purge.domain.stop import Stop

T0 = datetime(2026, 1, 1, 8, 0, tzinfo=UTC)


def record(
    *,
    partition: str = "p1",
    number: int = 1,
    offset: int = 0,
    consumed: int = 2,
    purged: int = 2,
    mode: RunMode = RunMode.EXECUTE,
    run_id: str = "run-1",
    fingerprint: str = "fp",
    started_minutes: float = 0,
    duration_minutes: float = 1,
    stop: Stop | None = None,
    discarded: tuple[Discarded, ...] = (),
    status: PurgeStatus = PurgeStatus.COMPLETED,
) -> BatchRecord:
    started = T0 + timedelta(minutes=started_minutes)
    return BatchRecord(
        run_id=run_id,
        mode=mode,
        partition=partition,
        batch_number=number,
        offset=offset,
        consumed=consumed,
        started_at=started,
        finished_at=started + timedelta(minutes=duration_minutes),
        source_fingerprint=fingerprint,
        requested=tuple(CandidateId(f"c{offset + i}") for i in range(max(consumed, purged))),
        purged=tuple(DocumentId(f"c{offset + i}") for i in range(purged)),
        discarded=discarded,
        purge=PurgeOutcome(status=status, http_status=200, latency_ms=12.5, detail=""),
        database_before=None,
        database_after=None,
        catch_up=(),
        health=None,
        stop=stop,
    )
