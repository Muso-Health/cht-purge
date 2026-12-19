from datetime import timedelta

from cht_purge.domain.progress import summarize
from cht_purge.domain.run import Partition, RunMode
from cht_purge.domain.stop import Stop, StopReason

from .builders import T0, record

PARTITIONS = (Partition("p1", 10), Partition("p2", 10))


def test_progress_per_partition() -> None:
    summary = summarize(
        PARTITIONS,
        [
            record(number=1, consumed=4, purged=3),
            record(number=2, offset=4, consumed=2, purged=2, started_minutes=1),
            record(number=3, offset=6, consumed=2, mode=RunMode.DRY_RUN, started_minutes=2),
        ],
    )
    p1, p2 = summary.partitions
    assert (p1.key, p1.total, p1.consumed, p1.purged, p1.remaining) == ("p1", 10, 6, 5, 4)
    assert p1.percent == 60.0
    assert (p2.consumed, p2.remaining, p2.percent) == (0, 10, 0.0)
    assert summary.total_remaining == 14


def test_rate_and_estimate_use_latest_execute_run() -> None:
    summary = summarize(
        (Partition("p1", 20),),
        [
            record(run_id="old", number=1, consumed=2, purged=2, started_minutes=-600),
            record(run_id="new", number=2, offset=2, consumed=6, purged=6, started_minutes=0),
            record(run_id="new", number=3, offset=8, consumed=6, purged=6, started_minutes=59),
        ],
    )
    assert summary.rate is not None
    assert summary.rate.candidates_per_hour == 12.0
    assert summary.rate.purged_per_hour == 12.0
    assert summary.estimated_remaining == timedelta(hours=6 / 12)
    assert summary.estimated_completion == T0 + timedelta(minutes=60) + timedelta(minutes=30)


def test_no_rate_without_execute_records() -> None:
    summary = summarize(PARTITIONS, [record(mode=RunMode.DRY_RUN)])
    assert summary.rate is None
    assert summary.estimated_completion is None


def test_last_alerts_and_last_stop() -> None:
    alert_a = Stop(StopReason.APPLICATION_SLOW, "slow")
    alert_b = Stop(StopReason.INDEX_CATCH_UP_TIMEOUT, "late")
    normal = Stop(StopReason.MAX_BATCHES_REACHED, "1 batch(es) done")
    summary = summarize(
        PARTITIONS,
        [
            record(number=1, stop=alert_a),
            record(number=2, offset=2, stop=alert_b, mode=RunMode.DRY_RUN),
            record(number=2, offset=2, stop=normal),
        ],
        alert_limit=5,
    )
    assert [alert.stop for alert in summary.last_alerts] == [alert_b, alert_a]
    assert summary.last_stop == normal
