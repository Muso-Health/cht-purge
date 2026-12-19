from datetime import timedelta

from cht_purge.application.ports import UnexpectedResponseError
from cht_purge.domain.health import ProbeSample
from cht_purge.domain.run import RunMode
from cht_purge.domain.stop import StopReason

from .world import VIEW, World


class TestPlanRun:
    def test_plans_from_checkpoint(self) -> None:
        world = World()
        world.runner().execute(RunMode.EXECUTE, max_batches=2)
        plan = world.plan().execute(RunMode.DRY_RUN, max_batches=3)
        position = plan.next_position()
        assert position is not None
        assert (position.partition, position.offset, position.batch_number) == ("2020", 0, 3)
        assert plan.run_id == world.clock.now().strftime("%Y%m%dT%H%M%S%fZ")
        assert plan.mode is RunMode.DRY_RUN

    def test_preview_lists_next_candidates(self) -> None:
        world = World()
        preview = world.plan().preview()
        assert preview.position is not None
        assert preview.candidates == ("a", "b")
        assert preview.document_ids == ("a", "b")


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
    def test_progress_rate_and_alerts(self) -> None:
        world = World()
        world.runner().execute(RunMode.EXECUTE, max_batches=2)
        world.store.purge_error = UnexpectedResponseError("HTTP 500")
        world.runner().execute(RunMode.EXECUTE, max_batches=1)

        report = world.status().execute()
        p2019, p2020 = report.summary.partitions
        assert (p2019.consumed, p2019.purged, p2019.remaining, p2019.percent) == (3, 3, 0, 100.0)
        assert (p2020.consumed, p2020.remaining) == (0, 2)
        assert report.summary.last_stop is not None
        assert report.summary.last_stop.reason is StopReason.PURGE_FAILED
        assert [a.stop.reason for a in report.summary.last_alerts] == [StopReason.PURGE_FAILED]
        assert report.source_matches_checkpoint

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
