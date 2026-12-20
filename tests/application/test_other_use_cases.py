from datetime import UTC, datetime, timedelta

from cht_purge.application.ports import UnexpectedResponseError
from cht_purge.application.use_cases import ReportStatus
from cht_purge.domain.batch import BatchSize
from cht_purge.domain.candidates import PartitionLimit
from cht_purge.domain.health import ProbeSample
from cht_purge.domain.pace import Pace
from cht_purge.domain.run import RunMode
from cht_purge.domain.schedule import Schedule, TimeRange, Weekday, Window
from cht_purge.domain.stop import StopReason
from cht_purge.domain.verification import VerificationScope

from .world import VIEW, World, eligible, settings

PACE = Pace(BatchSize(10), 5.0, 1)


class TestPlanRun:
    def test_numbers_after_the_last_batch(self) -> None:
        world = World()
        world.runner().execute(RunMode.EXECUTE, max_batches=2)
        plan = world.plan().execute(RunMode.DRY_RUN, max_batches=3)
        assert plan.next_batch_number == 3
        assert plan.run_id.startswith(world.clock.now().strftime("%Y%m%dT%H%M%S%fZ-"))
        assert plan.run_id != world.plan().execute(RunMode.DRY_RUN, max_batches=3).run_id
        assert plan.mode is RunMode.DRY_RUN
        assert plan.target == "document"

    def test_preview_lists_next_candidates(self) -> None:
        world = World()
        world.runner().execute(RunMode.EXECUTE, max_batches=1)
        preview = world.plan().preview()
        assert preview.batch_number == 2
        assert preview.candidates is not None
        assert preview.candidates.ids == ("c",)
        assert preview.document_ids == ("c",)

    def test_preview_when_nothing_is_left(self) -> None:
        world = World(partitions={"p": []})
        assert world.plan().preview().candidates is None

    def test_preview_within_a_partition_limit(self) -> None:
        world = World()
        assert world.plan().preview(PartitionLimit("2020")).candidates is not None
        world.runner().execute(RunMode.EXECUTE, max_batches=2)
        preview = world.plan().preview(PartitionLimit("2019"))
        assert preview.candidates is None
        assert preview.beyond_limit == "2020"


class TestCheckHealth:
    def test_healthy_report(self) -> None:
        world = World()
        report = world.check_health().execute()
        assert report.healthy
        assert report.snapshot is not None
        assert report.database is not None
        assert [lag.index for lag in report.lags] == [VIEW, world.config.indexes[1]]
        assert report.laggards == ()

    def test_reports_threshold_breaches(self) -> None:
        world = World()
        world.application.samples = (ProbeSample("/api/info", 10.0, ok=False, detail="503"),)
        world.monitor.pending[VIEW] = 5000
        report = world.check_health().execute()
        assert not report.healthy
        assert {stop.reason for stop in report.stops} == {
            StopReason.APPLICATION_ERROR_RATE,
            StopReason.INDEX_REBUILD_ALARM,
        }
        assert [lag.index for lag in report.laggards] == [VIEW]

    def test_unexpected_response_is_reported_not_raised(self) -> None:
        world = World()
        world.store.info_error = UnexpectedResponseError("HTTP 404 from _dbs_info")
        report = world.check_health().execute()
        assert not report.healthy
        assert [stop.reason for stop in report.stops] == [StopReason.UNEXPECTED_RESPONSE]

    def test_is_read_only(self) -> None:
        world = World()
        world.check_health().execute()
        assert world.store.purge_calls == []
        assert world.audit.records() == ()


class TestReportStatus:
    def test_shows_the_last_verification_pass_when_records_are_kept(self) -> None:
        world = World()
        world.runner().execute(RunMode.EXECUTE, max_batches=None)
        assert world.status().execute().last_verification is None
        report = world.verifier().execute(VerificationScope())
        status = ReportStatus(
            world.source, world.audit, world.clock, world.config, world.verification_log
        ).execute()
        assert status.last_verification == report.verification

    def test_progress_per_partition(self) -> None:
        world = World(documents=[eligible("a"), eligible("b")])
        world.runner().execute(RunMode.EXECUTE, max_batches=2)
        report = world.status().execute()
        p2019, p2020 = report.summary.partitions
        assert (p2019.purged, p2019.absent, p2019.pending, p2019.percent) == (2, 1, 0, 100.0)
        assert (p2020.pending, p2020.percent) == (2, 0.0)
        assert report.summary.total_pending == 2
        assert report.source_matches_checkpoint

    def test_alerts_and_last_stop(self) -> None:
        world = World()
        world.store.purge_error = UnexpectedResponseError("HTTP 500")
        world.runner().execute(RunMode.EXECUTE, max_batches=1)
        summary = world.status().execute().summary
        assert summary.last_stop is not None
        assert summary.last_stop.reason is StopReason.PURGE_FAILED
        assert [a.stop.reason for a in summary.last_alerts] == [StopReason.PURGE_FAILED]

    def test_rate_and_estimate(self) -> None:
        world = World()
        world.runner().execute(RunMode.EXECUTE, max_batches=2)
        summary = world.status().execute().summary
        assert summary.rate is not None
        assert summary.estimated_remaining is not None
        assert summary.estimated_remaining > timedelta(0)

    def test_flags_changed_source(self) -> None:
        world = World()
        world.runner().execute(RunMode.EXECUTE, max_batches=1)
        world.source.fingerprint_value = "other"
        assert not world.status().execute().source_matches_checkpoint

    def test_shows_the_current_window(self) -> None:
        night = Window("night", frozenset(Weekday), TimeRange.parse("22:00-06:00"), PACE)
        world = World(config=settings(schedule=Schedule(UTC, (night,))))
        window = world.status().execute().window
        assert window is not None
        assert not window.open
        assert window.next_opens_at == datetime(2026, 3, 1, 22, tzinfo=UTC)

    def test_no_window_without_schedule(self) -> None:
        assert World().status().execute().window is None


def test_a_health_check_reads_database_info_once() -> None:
    world = World()
    report = world.check_health().execute()
    assert report.database is not None
    assert world.store.info_calls == 1
