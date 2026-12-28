import dataclasses

import pytest

from cht_purge.domain.batch import BatchSize, PurgeStatus
from cht_purge.domain.candidates import (
    Candidate,
    CandidateCursor,
    CandidateSlice,
    PartitionLimit,
)
from cht_purge.domain.identifiers import CandidateId
from cht_purge.domain.pace import Pace
from cht_purge.domain.run import (
    BatchResult,
    CandidateSourceChangedError,
    Checkpoint,
    PurgeRun,
    RunMode,
)
from cht_purge.domain.stop import RunEnd, Stop, StopReason, run_end
from cht_purge.domain.timing import CatchUpWaits, Phase, PhaseTimes

from .builders import record


def start(
    *,
    mode: RunMode = RunMode.EXECUTE,
    max_batches: int | None = 10,
    last_batch_number: int = 0,
    recorded: str | None = None,
    fingerprint: str = "fp",
) -> PurgeRun:
    return PurgeRun.start(
        run_id="run-2",
        target="document",
        mode=mode,
        max_batches=max_batches,
        last_batch_number=last_batch_number,
        recorded_fingerprint=recorded,
        source_fingerprint=fingerprint,
    )


def slice_of(*ids: str, partition: str = "p1", position: str = "2") -> CandidateSlice:
    return CandidateSlice(
        tuple(Candidate(CandidateId(i), partition) for i in ids),
        CandidateCursor(partition, position),
        offset=0,
    )


class TestCheckpoint:
    def test_empty(self) -> None:
        checkpoint = Checkpoint.from_records([])
        assert checkpoint.offset("p1") == 0
        assert checkpoint.last_batch_number == 0
        assert checkpoint.source_fingerprint is None

    def test_sums_consumed_per_partition_from_execute_records_only(self) -> None:
        checkpoint = Checkpoint.from_records(
            [
                record(partition="p1", number=1, consumed=2),
                record(partition="p1", number=2, consumed=2, offset=2),
                record(partition="p1", number=3, consumed=2, offset=4, mode=RunMode.DRY_RUN),
                record(partition="p1", number=3, consumed=0, offset=4, purged=1),
            ]
        )
        assert checkpoint.offset("p1") == 4
        assert checkpoint.last_batch_number == 3

    def test_keeps_latest_fingerprint(self) -> None:
        checkpoint = Checkpoint.from_records(
            [record(fingerprint="a"), record(number=2, fingerprint="b")]
        )
        assert checkpoint.source_fingerprint == "b"


class TestPurgeRun:
    def test_numbers_batches_after_the_last_recorded_one(self) -> None:
        run = start(last_batch_number=4)
        assert run.begin(slice_of("a", "b")) == 5
        assert run.cursor is None

    def test_refuses_to_resume_with_changed_source(self) -> None:
        with pytest.raises(CandidateSourceChangedError):
            start(recorded="old", fingerprint="new")

    def test_record_advances_cursor_and_numbering(self) -> None:
        run = start()
        run.begin(slice_of("a", "b", position="2"))
        run.record(record(number=1, consumed=2, run_id="run-2"))
        assert run.cursor == CandidateCursor("p1", "2")
        assert run.begin(slice_of("c", position="3")) == 2

    def test_record_must_match_the_open_batch(self) -> None:
        run = start()
        with pytest.raises(ValueError, match="no batch"):
            run.record(record(number=1))
        run.begin(slice_of("a", "b"))
        with pytest.raises(ValueError, match="does not match"):
            run.record(record(number=2))

    def test_one_batch_at_a_time(self) -> None:
        run = start()
        run.begin(slice_of("a", "b"))
        with pytest.raises(ValueError, match="already open"):
            run.begin(slice_of("c"))

    def test_stops_after_max_batches_and_marks_the_record(self) -> None:
        run = start(max_batches=1)
        run.begin(slice_of("a", "b"))
        final = run.record(record(number=1, consumed=2))
        assert run.stop == Stop(StopReason.MAX_BATCHES_REACHED, "1 batch(es) done")
        assert final.stop == run.stop

    def test_unlimited_batches(self) -> None:
        run = start(max_batches=None)
        for number in range(1, 4):
            run.begin(slice_of("a", "b"))
            run.record(record(number=number, consumed=2))
        assert run.stop is None

    def test_no_batch_after_a_stop(self) -> None:
        run = start()
        run.halt(Stop(StopReason.CANDIDATES_EXHAUSTED, "done"))
        with pytest.raises(ValueError, match="stopped"):
            run.begin(slice_of("a"))

    def test_alert_in_record_stops_run(self) -> None:
        run = start()
        alert = Stop(StopReason.PARTIAL_PURGE, "b not purged")
        run.begin(slice_of("a", "b"))
        run.record(record(number=1, consumed=0, stop=alert))
        assert run.stop == alert

    def test_stop_cannot_be_overridden(self) -> None:
        run = start()
        run.halt(Stop(StopReason.NODE_MISSING, "x"))
        run.halt(Stop(StopReason.APPLICATION_SLOW, "y"))
        assert run.stop == Stop(StopReason.NODE_MISSING, "x")

    def test_max_batches_must_be_positive(self) -> None:
        with pytest.raises(ValueError, match="max_batches"):
            start(max_batches=0)

    def test_stop_reasons_know_if_they_are_alerts(self) -> None:
        normal = {
            StopReason.MAX_BATCHES_REACHED,
            StopReason.CANDIDATES_EXHAUSTED,
            StopReason.WINDOW_CLOSED,
            StopReason.MAX_DURATION_REACHED,
            StopReason.INTERRUPTED,
            StopReason.PARTITION_LIMIT_REACHED,
            StopReason.COMPACTION_WAIT_EXCEEDED,
        }
        for reason in StopReason:
            assert reason.is_alert is (reason not in normal)


class TestBatchResults:
    @pytest.mark.parametrize(
        ("purged", "status", "stop", "result"),
        [
            (2, PurgeStatus.COMPLETED, None, BatchResult.PURGED),
            (1, PurgeStatus.PARTIAL, Stop(StopReason.PARTIAL_PURGE, "x"), BatchResult.PURGED),
            (
                2,
                PurgeStatus.COMPLETED,
                Stop(StopReason.INDEX_CATCH_UP_TIMEOUT, "x"),
                BatchResult.PURGED,
            ),
            (0, PurgeStatus.NOTHING_TO_PURGE, None, BatchResult.NOTHING_TO_PURGE),
            (0, PurgeStatus.SKIPPED_DRY_RUN, None, BatchResult.DRY_RUN),
            (
                0,
                PurgeStatus.NOT_ATTEMPTED,
                Stop(StopReason.UNEXPECTED_RESPONSE, "x"),
                BatchResult.STOPPED_BEFORE_PURGE,
            ),
            (0, PurgeStatus.FAILED, Stop(StopReason.PURGE_FAILED, "x"), BatchResult.PURGE_FAILED),
            (0, PurgeStatus.PARTIAL, Stop(StopReason.PARTIAL_PURGE, "x"), BatchResult.PURGE_FAILED),
        ],
    )
    def test_each_batch_has_one_result(
        self, purged: int, status: PurgeStatus, stop: Stop | None, result: BatchResult
    ) -> None:
        assert BatchResult.of(record(purged=purged, status=status, stop=stop)) is result

    def test_a_run_counts_its_batches_by_result(self) -> None:
        run = start()
        for number in range(1, 4):
            run.begin(slice_of("a", "b"))
            run.record(
                record(
                    number=number,
                    purged=2 if number < 3 else 0,
                    status=PurgeStatus.COMPLETED if number < 3 else PurgeStatus.NOT_ATTEMPTED,
                    stop=None if number < 3 else Stop(StopReason.UNEXPECTED_RESPONSE, "HTTP 500"),
                )
            )
        assert run.batch_results == (
            (BatchResult.PURGED, 2),
            (BatchResult.STOPPED_BEFORE_PURGE, 1),
        )
        assert (run.batches_done, run.purged) == (3, 4)


class TestPace:
    def test_valid(self) -> None:
        pace = Pace(BatchSize(50), 10.0, 4)
        assert (pace.batch_size.value, pace.pause_seconds, pace.fetch_concurrency) == (50, 10.0, 4)

    def test_rejects_bad_values(self) -> None:
        with pytest.raises(ValueError, match="pause"):
            Pace(BatchSize(1), -1.0, 1)
        with pytest.raises(ValueError, match="fetch_concurrency"):
            Pace(BatchSize(1), 1.0, 0)
        with pytest.raises(ValueError, match="fetch_concurrency"):
            Pace(BatchSize(1), 1.0, 33)


class TestRunEnd:
    def test_candidates_exhausted_means_finished(self) -> None:
        assert run_end(Stop(StopReason.CANDIDATES_EXHAUSTED, "")) is RunEnd.FINISHED

    @pytest.mark.parametrize(
        "reason",
        [
            StopReason.MAX_BATCHES_REACHED,
            StopReason.WINDOW_CLOSED,
            StopReason.MAX_DURATION_REACHED,
            StopReason.INTERRUPTED,
            StopReason.PARTITION_LIMIT_REACHED,
        ],
    )
    def test_other_normal_reasons_are_clean_stops(self, reason: StopReason) -> None:
        assert run_end(Stop(reason, "")) is RunEnd.STOPPED

    def test_every_alert_is_an_alarm(self) -> None:
        for reason in StopReason:
            if reason.is_alert:
                assert run_end(Stop(reason, "")) is RunEnd.ALARM

    def test_a_run_without_a_stop_is_a_clean_stop(self) -> None:
        assert run_end(None) is RunEnd.STOPPED


class TestPartitionLimit:
    def test_admits_partitions_up_to_and_including_the_last(self) -> None:
        limit = PartitionLimit("2016")
        assert limit.admits("2015")
        assert limit.admits("2016")
        assert not limit.admits("2017")

    def test_follows_the_partition_order(self) -> None:
        assert PartitionLimit("2016").admits("2015-12")
        assert not PartitionLimit("2016").admits("2016-01")

    def test_must_name_a_partition(self) -> None:
        with pytest.raises(ValueError, match="partition"):
            PartitionLimit(" ")


def test_the_run_keeps_the_catch_up_wait_of_every_batch_that_waited() -> None:
    run = start()
    assert run.catch_up_waits is None
    waits = (PhaseTimes({Phase.CATCH_UP: 2.0}), PhaseTimes(), PhaseTimes({Phase.CATCH_UP: 62.0}))
    for number, phases in enumerate(waits, start=1):
        run.begin(slice_of("a", "b"))
        run.record(dataclasses.replace(record(number=number), phases=phases))
    assert run.catch_up_waits == CatchUpWaits(32.0, 62.0, 1)
