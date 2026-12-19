import pytest

from cht_purge.domain.batch import BatchSize
from cht_purge.domain.run import (
    CandidateSourceChangedError,
    Checkpoint,
    Partition,
    PurgeRun,
    RunMode,
)
from cht_purge.domain.stop import Stop, StopReason

from .builders import record

PARTITIONS = (Partition("p1", 5), Partition("p2", 3))


def start(
    checkpoint: Checkpoint | None = None,
    *,
    mode: RunMode = RunMode.EXECUTE,
    max_batches: int = 10,
    size: int = 2,
    fingerprint: str = "fp",
) -> PurgeRun:
    return PurgeRun.start(
        run_id="run-2",
        mode=mode,
        max_batches=max_batches,
        batch_size=BatchSize(size),
        partitions=PARTITIONS,
        checkpoint=checkpoint or Checkpoint.empty(),
        source_fingerprint=fingerprint,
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
        assert checkpoint.purged("p1") == 5

    def test_keeps_latest_fingerprint(self) -> None:
        checkpoint = Checkpoint.from_records(
            [record(fingerprint="a"), record(number=2, fingerprint="b")]
        )
        assert checkpoint.source_fingerprint == "b"


class TestPurgeRun:
    def test_first_position_starts_at_beginning(self) -> None:
        position = start().next_position()
        assert position is not None
        assert (position.partition, position.offset, position.limit, position.batch_number) == (
            "p1",
            0,
            2,
            1,
        )

    def test_resumes_after_checkpoint(self) -> None:
        checkpoint = Checkpoint.from_records(
            [record(number=1, consumed=2), record(number=2, offset=2, consumed=2)]
        )
        position = start(checkpoint).next_position()
        assert position is not None
        assert (position.partition, position.offset, position.limit, position.batch_number) == (
            "p1",
            4,
            1,
            3,
        )

    def test_moves_to_next_partition_and_never_spans_two(self) -> None:
        checkpoint = Checkpoint.from_records([record(consumed=5)])
        position = start(checkpoint).next_position()
        assert position is not None
        assert (position.partition, position.offset, position.limit) == ("p2", 0, 2)

    def test_refuses_to_resume_with_changed_source(self) -> None:
        checkpoint = Checkpoint.from_records([record(fingerprint="old")])
        with pytest.raises(CandidateSourceChangedError):
            start(checkpoint, fingerprint="new")

    def test_advances_in_memory_after_each_record(self) -> None:
        run = start()
        run.record(record(number=1, consumed=2, run_id="run-2"))
        position = run.next_position()
        assert position is not None
        assert (position.offset, position.batch_number) == (2, 2)

    def test_failed_batch_does_not_advance(self) -> None:
        run = start()
        run.record(record(number=1, consumed=0))
        position = run.next_position()
        assert position is not None
        assert position.offset == 0

    def test_record_must_match_position(self) -> None:
        run = start()
        with pytest.raises(ValueError, match="does not match"):
            run.record(record(number=1, offset=2))

    def test_stops_after_max_batches(self) -> None:
        run = start(max_batches=1)
        run.record(record(number=1, consumed=2))
        assert run.stop == Stop(StopReason.MAX_BATCHES_REACHED, "1 batch(es) done")
        assert run.next_position() is None

    def test_stops_when_candidates_exhausted(self) -> None:
        checkpoint = Checkpoint.from_records(
            [record(consumed=5), record(number=2, partition="p2", consumed=3)]
        )
        run = start(checkpoint)
        assert run.next_position() is None
        assert run.stop is not None
        assert run.stop.reason is StopReason.CANDIDATES_EXHAUSTED

    def test_alert_in_record_stops_run(self) -> None:
        run = start()
        alert = Stop(StopReason.PARTIAL_PURGE, "b not purged")
        run.record(record(number=1, consumed=0, stop=alert))
        assert run.stop == alert
        assert run.next_position() is None

    def test_stop_cannot_be_overridden(self) -> None:
        run = start()
        run.halt(Stop(StopReason.NODE_MISSING, "x"))
        run.halt(Stop(StopReason.APPLICATION_SLOW, "y"))
        assert run.stop == Stop(StopReason.NODE_MISSING, "x")

    def test_max_batches_must_be_positive(self) -> None:
        with pytest.raises(ValueError, match="max_batches"):
            start(max_batches=0)

    def test_stop_reasons_know_if_they_are_alerts(self) -> None:
        assert not StopReason.MAX_BATCHES_REACHED.is_alert
        assert not StopReason.CANDIDATES_EXHAUSTED.is_alert
        assert StopReason.PURGE_FAILED.is_alert
