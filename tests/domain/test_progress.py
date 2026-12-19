from datetime import timedelta

from cht_purge.domain.audit import RunRecord
from cht_purge.domain.batch import Discarded, DiscardKind
from cht_purge.domain.identifiers import CandidateId, DocumentId
from cht_purge.domain.progress import (
    PartitionProgress,
    alerts_of,
    file_progress,
    last_batch_number,
    latest_run_batches,
    recorded_fingerprint,
    summarize,
)
from cht_purge.domain.run import RunMode
from cht_purge.domain.stop import Stop, StopReason

from .builders import T0, record


def run(run_id: str, stop: Stop | None, minutes: float = 0, finished: bool = True) -> RunRecord:
    started = T0 + timedelta(minutes=minutes)
    return RunRecord(
        run_id=run_id,
        target="document",
        mode=RunMode.EXECUTE,
        max_batches=1,
        started_at=started,
        source_fingerprint="fp",
        finished_at=started + timedelta(minutes=1) if finished else None,
        stop=stop,
        batches=1,
    )


class TestPartitionProgress:
    def test_counts_and_percent(self) -> None:
        progress = PartitionProgress("p", total=10, purged=3, absent=2, skipped=1, pending=4)
        assert progress.done == 6
        assert progress.percent == 60.0

    def test_empty_partition_is_complete(self) -> None:
        assert PartitionProgress("p", 0, 0, 0, 0, 0).percent == 100.0


class TestFileProgress:
    def test_counts_outcomes_of_completed_execute_batches_only(self) -> None:
        records = [
            record(
                number=1,
                consumed=4,
                purged=2,
                discarded=(
                    Discarded(CandidateId("c2"), DocumentId("c2"), DiscardKind.MISSING),
                    Discarded(CandidateId("c3"), DocumentId("c3"), DiscardKind.INELIGIBLE, "x"),
                ),
            ),
            record(number=2, offset=4, consumed=0, purged=1),
            record(number=3, offset=4, consumed=2, purged=2, mode=RunMode.DRY_RUN),
        ]
        (p1, p2) = file_progress({"p1": 10, "p2": 5}, records)
        assert (p1.total, p1.purged, p1.absent, p1.skipped, p1.pending) == (10, 2, 1, 1, 6)
        assert (p2.key, p2.pending) == ("p2", 5)


class TestQueries:
    def test_last_batch_number_and_fingerprint_from_execute_batches(self) -> None:
        records = [
            record(number=1, fingerprint="a"),
            record(number=2, fingerprint="b"),
            record(number=9, mode=RunMode.DRY_RUN, fingerprint="c"),
        ]
        assert last_batch_number(records) == 2
        assert recorded_fingerprint(records) == "b"

    def test_latest_run_batches(self) -> None:
        records = [
            record(run_id="old", number=1),
            record(run_id="new", number=2),
            record(run_id="dry", number=3, mode=RunMode.DRY_RUN),
        ]
        assert [r.batch_number for r in latest_run_batches(records)] == [2]

    def test_alerts_come_from_runs_newest_first(self) -> None:
        slow = Stop(StopReason.APPLICATION_SLOW, "slow")
        late = Stop(StopReason.INDEX_CATCH_UP_TIMEOUT, "late")
        runs = [
            run("a", slow),
            run("b", Stop(StopReason.MAX_BATCHES_REACHED, "1")),
            run("c", late, minutes=5),
        ]
        assert [a.stop for a in alerts_of(runs, limit=5)] == [late, slow]
        assert [a.stop for a in alerts_of(runs, limit=1)] == [late]


def test_summary_with_rate_and_estimate() -> None:
    batches = [
        record(run_id="new", number=2, offset=2, consumed=6, purged=6, started_minutes=0),
        record(run_id="new", number=3, offset=8, consumed=6, purged=6, started_minutes=59),
    ]
    summary = summarize(
        (PartitionProgress("p1", 20, 14, 0, 0, 6),),
        batches,
        alerts=(),
        last_run=run("new", Stop(StopReason.MAX_BATCHES_REACHED, "2"), minutes=59),
    )
    assert summary.rate is not None
    assert summary.rate.candidates_per_hour == 12.0
    assert summary.rate.purged_per_hour == 12.0
    assert summary.estimated_remaining == timedelta(hours=0.5)
    assert summary.estimated_completion == T0 + timedelta(minutes=90)
    assert summary.total_pending == 6
    assert summary.last_stop == Stop(StopReason.MAX_BATCHES_REACHED, "2")
    assert summary.last_run_unfinished is False


def test_summary_without_batches() -> None:
    summary = summarize((PartitionProgress("p", 3, 0, 0, 0, 3),), (), alerts=(), last_run=None)
    assert summary.rate is None
    assert summary.estimated_completion is None
    assert summary.last_stop is None


def test_unfinished_last_run_is_flagged() -> None:
    summary = summarize((), (), alerts=(), last_run=run("x", None, finished=False))
    assert summary.last_run_unfinished
