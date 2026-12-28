import dataclasses
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from cht_purge.application.ports import (
    AuditLogUnavailableError,
    UnavailableError,
    UnexpectedResponseError,
)
from cht_purge.application.settings import PurgeSettings
from cht_purge.domain.audit import BatchRecord, RunRecord
from cht_purge.domain.batch import BatchSize, DiscardKind, PurgeLimits, PurgeRequest, PurgeStatus
from cht_purge.domain.candidates import PartitionLimit
from cht_purge.domain.compaction import (
    CompactionAction,
    CompactionPolicy,
    CompactionRule,
    CompactionWaitEnd,
    StalledCompaction,
    WaitOutcome,
)
from cht_purge.domain.health import ActiveTask, ClusterHealth, CompactionKind, ProbeSample
from cht_purge.domain.identifiers import CandidateId, DocumentId, Revision
from cht_purge.domain.indexes import IndexState, PollSchedule, WatchedIndex
from cht_purge.domain.outcomes import OutcomeStatus
from cht_purge.domain.pace import Pace, PaceOverride
from cht_purge.domain.retry import Retry
from cht_purge.domain.run import BatchResult, RunMode
from cht_purge.domain.schedule import (
    Schedule,
    TimeRange,
    Weekday,
    WhenClosed,
    Window,
    WindowSpan,
)
from cht_purge.domain.stop import StopReason
from cht_purge.domain.timing import CatchUpWaits, Phase, PhaseTimes

from .world import INFO, NOUVEAU, VIEW, World, eligible, ineligible, settings

SIZE_READINGS = 2


class TestDryRun:
    def test_never_purges_and_reports_the_skip(self) -> None:
        world = World()
        report = world.runner().execute(RunMode.DRY_RUN, max_batches=2)

        assert world.store.purge_calls == []
        assert [r.purge.status for r in report.records] == [PurgeStatus.SKIPPED_DRY_RUN] * 2
        assert [r.requested for r in report.records] == [("a", "b"), ("c",)]
        assert report.stop is not None
        assert report.stop.reason is StopReason.MAX_BATCHES_REACHED

    def test_dry_run_does_not_move_the_checkpoint(self) -> None:
        world = World()
        world.runner().execute(RunMode.DRY_RUN, max_batches=2)
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.records[0].requested == ("a", "b")

    def test_explains_discarded_candidates(self) -> None:
        world = World(documents=[eligible("a"), ineligible("b")])
        record = world.runner().execute(RunMode.DRY_RUN, max_batches=1).records[0]
        assert [(d.candidate_id, d.kind) for d in record.discarded] == [
            ("b", DiscardKind.INELIGIBLE)
        ]
        assert record.purged == ()


class TestExecute:
    def test_purges_every_leaf_revision_of_eligible_documents(self) -> None:
        world = World(documents=[eligible("a", conflict=True), eligible("b")])
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)

        assert world.store.purge_calls == [
            {
                DocumentId("a"): (Revision("2-a"), Revision("2-ac"), Revision("3-ad")),
                DocumentId("b"): (Revision("2-b"), Revision("3-bd")),
            }
        ]
        record = report.records[0]
        assert record.purged == ("a", "b")
        assert record.purge.status is PurgeStatus.COMPLETED
        assert record.consumed == 2
        assert record.database_before is not None
        assert record.database_after is not None
        assert record.database_after.purge_seq.number > record.database_before.purge_seq.number
        assert record.health is not None
        assert record.stop is not None
        assert record.stop.reason is StopReason.MAX_BATCHES_REACHED
        assert world.audit.records() == (record,)

    def test_missing_documents_are_skipped_not_errors(self) -> None:
        world = World(documents=[eligible("b")])
        record = world.runner().execute(RunMode.EXECUTE, max_batches=1).records[0]
        assert record.purged == ("b",)
        assert [(d.candidate_id, d.kind) for d in record.discarded] == [("a", DiscardKind.MISSING)]

    def test_nothing_to_purge_still_advances(self) -> None:
        world = World(documents=[])
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.records[0].purge.status is PurgeStatus.NOTHING_TO_PURGE
        assert report.records[0].consumed == 2
        assert world.store.purge_calls == []

    def test_fetches_at_most_one_batch_and_never_spans_partitions(self) -> None:
        world = World(config=settings(pace=Pace(BatchSize(100), 30.0, 1)))
        world.runner().execute(RunMode.EXECUTE, max_batches=5)
        assert world.store.fetch_calls == [["a", "b", "c"], ["d", "e"]]

    def test_pauses_between_batches_but_not_after_the_last(self) -> None:
        world = World()
        world.runner().execute(RunMode.EXECUTE, max_batches=2)
        assert world.clock.sleeps.count(30.0) == 1

    def test_waits_for_indexes_and_records_catch_up_time(self) -> None:
        world = World()
        world.monitor.polls_to_catch_up = 3
        record = world.runner().execute(RunMode.EXECUTE, max_batches=1).records[0]
        assert [(c.index, c.caught_up) for c in record.catch_up] == [(VIEW, True), (NOUVEAU, True)]
        assert record.catch_up[0].seconds == 15.0
        assert world.clock.sleeps.count(5.0) == 3

    def test_records_how_far_behind_each_index_was_at_first(self) -> None:
        world = World()
        world.monitor.polls_to_catch_up = 3
        world.monitor.pending[VIEW] = 0
        world.store.before_purge = lambda _: world.store.write(eligible("written-meanwhile"))
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        for index in report.records[0].catch_up:
            assert (index.initial_pending_changes, index.initial_purge_seq_behind) == (1, 1)
            assert (index.pending_changes, index.purge_seq_behind) == (0, 0)
        assert report.catch_up_waits == CatchUpWaits(15.0, 15.0, 0)

    def test_index_never_more_than_one_batch_behind(self) -> None:
        world = World()
        world.monitor.polls_to_catch_up = 2
        lag_at_purge: list[int] = []

        def before_purge(_: Mapping[DocumentId, tuple[Revision, ...]]) -> None:
            lag_at_purge.append(world.monitor.max_purge_seq_behind())

        world.store.before_purge = before_purge
        world.runner().execute(RunMode.EXECUTE, max_batches=3)
        assert lag_at_purge == [0, 0, 0]

    def test_resumes_after_last_batch_without_repurging(self) -> None:
        world = World()
        world.runner().execute(RunMode.EXECUTE, max_batches=1)
        world.runner().execute(RunMode.EXECUTE, max_batches=10)

        purged = [doc_id for call in world.store.purge_calls for doc_id in call]
        assert purged == ["a", "b", "c", "d", "e"]
        numbers = [r.batch_number for r in world.audit.records()]
        assert numbers == [1, 2, 3]
        last_run = world.audit.last_run()
        assert last_run is not None
        assert last_run.stop is not None
        assert last_run.stop.reason is StopReason.CANDIDATES_EXHAUSTED

    def test_run_with_nothing_left_reports_exhausted(self) -> None:
        world = World(partitions={"p": []})
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.records == ()
        assert report.stop is not None
        assert report.stop.reason is StopReason.CANDIDATES_EXHAUSTED

    def test_holds_the_audit_lock_while_running(self) -> None:
        world = World()
        held: list[bool] = []
        world.store.before_purge = lambda _: held.append(world.audit.locked)
        world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert held == [True]
        assert not world.audit.locked


class TestPartitionLimit:
    def test_runs_no_batch_beyond_the_limit(self) -> None:
        world = World(config=settings(pace=Pace(BatchSize(100), 30.0, 1)))
        report = world.runner().execute(
            RunMode.EXECUTE, max_batches=None, up_to=PartitionLimit("2019")
        )
        assert world.store.fetch_calls == [["a", "b", "c"]]
        assert report.stop is not None
        assert report.stop.reason is StopReason.PARTITION_LIMIT_REACHED
        assert "2019" in report.stop.detail
        assert "2020" in report.stop.detail
        assert world.source.status("document", "d") is OutcomeStatus.PENDING

    def test_nothing_left_within_the_limit_purges_nothing(self) -> None:
        world = World()
        world.runner().execute(RunMode.EXECUTE, max_batches=1)
        report = world.runner().execute(
            RunMode.EXECUTE, max_batches=None, up_to=PartitionLimit("2018")
        )
        assert report.records == ()
        assert report.preflight is None
        assert report.stop is not None
        assert report.stop.reason is StopReason.PARTITION_LIMIT_REACHED
        last_run = world.audit.last_run()
        assert last_run is not None
        assert last_run.stop == report.stop

    def test_nothing_left_at_all_is_still_exhausted(self) -> None:
        world = World(partitions={"2016": []})
        report = world.runner().execute(
            RunMode.EXECUTE, max_batches=1, up_to=PartitionLimit("2016")
        )
        assert report.stop is not None
        assert report.stop.reason is StopReason.CANDIDATES_EXHAUSTED


class TestStopConditions:
    def test_purge_error_stops_and_keeps_candidates_for_retry(self) -> None:
        world = World()
        world.store.purge_error = UnexpectedResponseError("HTTP 500 from _purge")
        report = world.runner().execute(RunMode.EXECUTE, max_batches=5)

        assert len(report.records) == 1
        record = report.records[0]
        assert record.purge.status is PurgeStatus.FAILED
        assert record.consumed == 0
        assert record.stop is not None
        assert record.stop.reason is StopReason.PURGE_FAILED
        assert "HTTP 500" in record.stop.detail

    def test_partial_purge_stops_and_rerun_retries_only_the_rest(self) -> None:
        world = World()
        world.store.ignore_on_purge = {DocumentId("b")}
        report = world.runner().execute(RunMode.EXECUTE, max_batches=5)
        record = report.records[0]
        assert record.purge.status is PurgeStatus.PARTIAL
        assert record.purged == ("a",)
        assert record.stop is not None
        assert record.stop.reason is StopReason.PARTIAL_PURGE
        assert "b" in record.stop.detail

        assert world.source.status("document", "a") is OutcomeStatus.PURGED
        assert world.source.status("document", "b") is OutcomeStatus.PENDING

        world.store.ignore_on_purge = set()
        retry = world.runner().execute(RunMode.EXECUTE, max_batches=1).records[0]
        assert retry.requested == ("b", "c")
        assert retry.purged == ("b", "c")

    def test_index_catch_up_timeout_after_purge(self) -> None:
        world = World()
        world.monitor.polls_to_catch_up = None
        report = world.runner().execute(RunMode.EXECUTE, max_batches=5)
        record = report.records[0]
        assert record.purge.status is PurgeStatus.COMPLETED
        assert record.consumed == 2
        assert record.stop is not None
        assert record.stop.reason is StopReason.INDEX_CATCH_UP_TIMEOUT
        assert [c.caught_up for c in record.catch_up] == [False, False]
        assert len(world.store.purge_calls) == 1

    def test_index_behind_before_purge_prevents_purge(self) -> None:
        world = World()
        world.store.advance_purge_seq(1)
        world.monitor.polls_to_catch_up = None
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        record = report.records[0]
        assert record.purge.status is PurgeStatus.NOT_ATTEMPTED
        assert record.consumed == 0
        assert record.stop is not None
        assert record.stop.reason is StopReason.INDEX_CATCH_UP_TIMEOUT
        assert world.store.purge_calls == []

    def test_rebuild_alarm_prevents_purge(self) -> None:
        world = World()
        world.monitor.pending[VIEW] = 5000
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.stop is not None
        assert report.stop.reason is StopReason.INDEX_REBUILD_ALARM
        assert world.store.purge_calls == []

    def test_a_large_view_compaction_is_not_a_rebuild(self) -> None:
        world = World()
        world.cluster.tasks = (
            ActiveTask(
                type="view_compaction",
                database="shards/e0000000-ffffffff/medic.1700000000",
                design_document="_design/medic-client",
                phase="ids",
                changes_done=347_604,
                total_changes=55_988_339,
            ),
            ActiveTask(
                type="database_compaction",
                database="shards/00000000-1fffffff/medic.1700000000",
                total_changes=55_988_339,
            ),
        )
        report = world.runner().execute(RunMode.EXECUTE, max_batches=2)
        assert report.stop is not None
        assert report.stop.reason is StopReason.MAX_BATCHES_REACHED
        assert len(world.store.purge_calls) == 2

    def test_an_indexer_with_a_large_backlog_is_a_rebuild(self) -> None:
        world = World()
        world.cluster.tasks = (
            ActiveTask(
                type="indexer",
                database="shards/e0000000-ffffffff/medic.1700000000",
                design_document="_design/medic-client",
                total_changes=55_988_339,
            ),
        )
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.stop is not None
        assert report.stop.reason is StopReason.INDEX_REBUILD_ALARM
        assert report.stop.detail.startswith("indexer _design/medic-client on shards/")
        assert world.store.purge_calls == []

    def test_slow_application_after_batch_stops_the_run(self) -> None:
        world = World()

        def slow_after_purge(_: Mapping[DocumentId, tuple[Revision, ...]]) -> None:
            world.application.samples = (ProbeSample("/api/info", 5000.0, ok=True, detail="200"),)

        world.store.before_purge = slow_after_purge
        report = world.runner().execute(RunMode.EXECUTE, max_batches=5)
        assert len(report.records) == 1
        assert report.stop is not None
        assert report.stop.reason is StopReason.APPLICATION_SLOW
        assert len(world.store.purge_calls) == 1

    def test_missing_node_at_preflight_purges_nothing(self) -> None:
        world = World()
        world.cluster.all_nodes = ("couchdb@a",)
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.records == ()
        assert report.stop is not None
        assert report.stop.reason is StopReason.NODE_MISSING
        assert world.store.fetch_calls == []

    def test_unexpected_response_stops_the_run(self) -> None:
        world = World()
        world.store.fetch_error = UnexpectedResponseError("HTTP 502 from bulk fetch")
        report = world.runner().execute(RunMode.EXECUTE, max_batches=3)
        record = report.records[0]
        assert record.stop is not None
        assert record.stop.reason is StopReason.UNEXPECTED_RESPONSE
        assert record.purge.status is PurgeStatus.NOT_ATTEMPTED
        assert record.consumed == 0
        assert world.store.purge_calls == []

    def test_unexpected_response_at_preflight(self) -> None:
        world = World()
        world.cluster.error = UnexpectedResponseError("HTTP 401")
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.stop is not None
        assert report.stop.reason is StopReason.UNEXPECTED_RESPONSE
        assert report.records == ()

    def test_changed_candidate_source_refuses_to_resume(self) -> None:
        world = World()
        world.runner().execute(RunMode.EXECUTE, max_batches=1)
        world.source.fingerprint_value = "edited"
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.stop is not None
        assert report.stop.reason is StopReason.CANDIDATE_SOURCE_CHANGED
        assert len(world.store.purge_calls) == 1

    def test_failing_candidate_source_is_unexpected(self) -> None:
        world = World()
        world.source.error = UnexpectedResponseError("connection refused")
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.stop is not None
        assert report.stop.reason is StopReason.UNEXPECTED_RESPONSE
        assert world.store.purge_calls == []


class TestOutcomes:
    def test_execute_records_an_outcome_for_every_settled_candidate(self) -> None:
        world = World(documents=[eligible("a"), ineligible("c"), eligible("d")])
        world.runner().execute(RunMode.EXECUTE, max_batches=10)
        assert [world.source.status("document", c) for c in "abcde"] == [
            OutcomeStatus.PURGED,
            OutcomeStatus.ABSENT,
            OutcomeStatus.SKIPPED,
            OutcomeStatus.PURGED,
            OutcomeStatus.ABSENT,
        ]
        skipped = world.source.outcomes["document"][CandidateId("c")]
        assert skipped.reason == "rev 1-x: field 'type' is 'person', expected 'data_record'"
        assert skipped.batch_number == 2

    def test_dry_run_records_no_outcome(self) -> None:
        world = World()
        world.runner().execute(RunMode.DRY_RUN, max_batches=3)
        assert world.source.outcomes == {}

    def test_crash_between_purge_and_record_is_settled_as_absent(self) -> None:
        world = World()
        world.source.record_error = UnexpectedResponseError("database went away")
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.stop is not None
        assert report.stop.reason is StopReason.UNEXPECTED_RESPONSE
        assert len(world.store.purge_calls) == 1

        world.source.record_error = None
        world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert len(world.store.purge_calls) == 1
        assert world.source.status("document", "a") is OutcomeStatus.ABSENT
        assert world.source.status("document", "b") is OutcomeStatus.ABSENT
        purged = sum(p.purged for p in world.source.progress(world.config.target))
        assert purged == 0

    def test_related_documents_wait_for_their_own_document(self) -> None:
        documents = [eligible(f"{c}-info") for c in "abcde"] + [eligible("a"), ineligible("b")]
        world = World(documents=documents)
        world.runner().execute(RunMode.EXECUTE, max_batches=10)
        assert world.source.status("document", "b") is OutcomeStatus.SKIPPED

        world.config = settings(target=INFO)
        world.runner().execute(RunMode.EXECUTE, max_batches=10)
        purged = [d for call in world.store.purge_calls for d in call if d.endswith("-info")]
        assert purged == ["a-info", "c-info", "d-info", "e-info"]
        assert world.source.status("info", "b") is OutcomeStatus.SKIPPED
        reason = world.source.outcomes["info"][CandidateId("b")].reason
        assert reason == "document skipped by target 'document'"
        assert all("b-info" not in call for call in world.store.purge_calls)

    def test_related_target_never_processes_a_blocked_candidate(self) -> None:
        world = World(documents=[eligible("a-info")], config=settings(target=INFO))
        report = world.runner().execute(RunMode.EXECUTE, max_batches=5)
        assert report.records == ()
        assert world.store.fetch_calls == []

    def test_fetch_concurrency_comes_from_the_pace(self) -> None:
        world = World(config=settings(pace=Pace(BatchSize(2), 0.0, 8)))
        world.runner().execute(RunMode.DRY_RUN, max_batches=1)
        assert world.store.fetch_concurrency == [8]

    def test_fetch_time_is_recorded_per_batch(self) -> None:
        world = World()
        world.store.before_fetch = lambda ids: world.clock.sleep(0.25 * len(ids))
        report = world.runner().execute(RunMode.DRY_RUN, max_batches=2)
        assert [r.fetch_seconds for r in report.records] == [0.5, 0.25]

    def test_no_fetch_time_when_nothing_was_fetched(self) -> None:
        world = World()
        world.store.fetch_error = UnexpectedResponseError("GET /medic/a: HTTP 500")
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.records[0].fetch_seconds is None

    def test_purges_run_one_at_a_time_after_the_fetch(self) -> None:
        world = World()
        events: list[str] = []
        world.store.before_fetch = lambda ids: events.append("fetch")
        world.store.before_purge = lambda request: events.append("purge")
        world.runner().execute(RunMode.EXECUTE, max_batches=2)
        assert events == ["fetch", "purge", "fetch", "purge"]


class TestRunRecords:
    def test_each_run_is_recorded_with_its_stop(self) -> None:
        world = World()
        world.runner().execute(RunMode.EXECUTE, max_batches=1)
        (run,) = world.audit.runs
        assert run.finished_at is not None
        assert run.batches == 1
        assert run.stop is not None
        assert run.stop.reason is StopReason.MAX_BATCHES_REACHED

    def test_preflight_failure_is_recorded_as_an_alert(self) -> None:
        world = World()
        world.cluster.all_nodes = ("couchdb@a",)
        world.runner().execute(RunMode.EXECUTE, max_batches=1)
        (alert,) = world.audit.recent_alerts(5)
        assert alert.stop.reason is StopReason.NODE_MISSING

    def test_interruption_is_recorded_and_propagated(self) -> None:
        world = World()

        def interrupt(_: Mapping[DocumentId, tuple[Revision, ...]]) -> None:
            raise KeyboardInterrupt

        world.store.before_purge = interrupt
        with pytest.raises(KeyboardInterrupt):
            world.runner().execute(RunMode.EXECUTE, max_batches=1)
        (run,) = world.audit.runs
        assert run.stop is not None
        assert run.stop.reason is StopReason.INTERRUPTED
        assert not world.audit.locked


@pytest.mark.parametrize("mode", [RunMode.DRY_RUN, RunMode.EXECUTE])
def test_every_batch_is_audited_with_its_mode(mode: RunMode) -> None:
    world = World()
    world.runner().execute(mode, max_batches=2)
    assert [r.mode for r in world.audit.records()] == [mode, mode]


def test_reports_each_batch_as_it_finishes() -> None:
    world = World()
    seen: list[int] = []
    report = world.runner().execute(
        RunMode.DRY_RUN, max_batches=2, on_batch=lambda r: seen.append(r.batch_number)
    )
    assert seen == [r.batch_number for r in report.records] == [1, 2]


EVERY_DAY = frozenset(Weekday)
FAST = Pace(BatchSize(1), 60.0, 2)


def window(hours: str, pace: Pace = FAST, name: str = "morning") -> Window:
    return Window(name, EVERY_DAY, TimeRange.parse(hours), pace)


def windowed(*windows: Window, **overrides: Any) -> PurgeSettings:
    return settings(schedule=Schedule(UTC, windows), **overrides)


class TestOperatingWindows:
    def test_no_batch_starts_outside_a_window(self) -> None:
        world = World(config=windowed(window("10:00-11:00")))
        report = world.runner().execute(RunMode.EXECUTE, max_batches=None)
        assert report.records == ()
        assert report.stop is not None
        assert report.stop.reason is StopReason.WINDOW_CLOSED
        assert not report.stop.reason.is_alert
        assert world.store.fetch_calls == []
        assert world.cluster.calls == 0

    def test_batches_follow_the_pace_of_the_open_window(self) -> None:
        world = World(config=windowed(window("08:00-12:00")))
        report = world.runner().execute(RunMode.DRY_RUN, max_batches=2)
        assert [r.requested for r in report.records] == [("a",), ("b",)]
        assert [r.window for r in report.records] == ["morning", "morning"]
        assert world.store.fetch_concurrency == [2, 2]
        assert world.clock.sleeps.count(60.0) == 1

    def test_a_closing_window_lets_the_batch_finish_then_stops(self) -> None:
        world = World(config=windowed(window("08:00-09:01")))
        report = world.runner().execute(RunMode.DRY_RUN, max_batches=None)
        assert len(report.records) == 1
        assert report.records[0].stop is None
        assert report.stop is not None
        assert report.stop.reason is StopReason.WINDOW_CLOSED
        last_run = world.audit.last_run()
        assert last_run is not None
        assert last_run.stop == report.stop

    def test_waits_for_the_next_window_and_checks_health_again(self) -> None:
        world = World(config=windowed(window("10:00-11:00")))
        report = world.runner().execute(RunMode.DRY_RUN, max_batches=1, when_closed=WhenClosed.WAIT)
        assert len(report.records) == 1
        assert report.records[0].started_at == datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
        assert sum(world.clock.sleeps) >= 3600
        assert max(world.clock.sleeps) <= 600

    def test_health_is_checked_again_after_a_wait(self) -> None:
        world = World(config=windowed(window("09:00-09:01"), window("10:00-11:00", name="b")))
        report = world.runner().execute(
            RunMode.DRY_RUN, max_batches=None, when_closed=WhenClosed.WAIT
        )
        assert [r.window for r in report.records] == ["morning", "b", "b", "b", "b"]
        assert report.stop is not None
        assert report.stop.reason is StopReason.CANDIDATES_EXHAUSTED
        batches, preflights = 5, 2
        assert world.application.calls == batches + preflights

    def test_max_duration_stops_the_run(self) -> None:
        world = World(config=settings(max_run_seconds=20.0))
        report = world.runner().execute(RunMode.DRY_RUN, max_batches=None)
        assert len(report.records) == 1
        assert report.stop is not None
        assert report.stop.reason is StopReason.MAX_DURATION_REACHED
        assert not report.stop.reason.is_alert

    def test_waiting_never_outlasts_the_maximum_duration(self) -> None:
        world = World(config=windowed(window("10:00-11:00"), max_run_seconds=600.0))
        report = world.runner().execute(
            RunMode.DRY_RUN, max_batches=None, when_closed=WhenClosed.WAIT
        )
        assert report.records == ()
        assert report.stop is not None
        assert report.stop.reason is StopReason.MAX_DURATION_REACHED
        assert world.clock.sleeps == []


class TestLostRecords:
    def test_unfinished_runs_are_closed_as_abandoned_by_the_next_run(self) -> None:
        world = World()
        world.audit.start_run(
            RunRecord("old", "document", RunMode.EXECUTE, 1, world.clock.now(), "memory")
        )
        report = world.runner().execute(RunMode.DRY_RUN, max_batches=1)
        assert report.abandoned == ("old",)
        old = world.audit.runs[0]
        assert old.finished_at is not None
        assert old.stop is not None
        assert old.stop.reason is StopReason.ABANDONED
        assert old.stop.reason.is_alert

    def test_records_lost_mid_run_stop_the_run_cleanly(self) -> None:
        world = World()
        world.audit.unavailable = AuditLogUnavailableError("database unreachable")
        report = world.runner().execute(RunMode.EXECUTE, max_batches=3)
        assert report.stop is not None
        assert report.stop.reason is StopReason.RECORDS_UNAVAILABLE
        assert report.stop.reason.is_alert
        assert len(world.store.purge_calls) == 1
        assert not world.audit.locked

        world.audit.unavailable = None
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.abandoned == (world.audit.runs[0].run_id,)
        assert len(world.store.purge_calls) == 2


class TestWindowOutlook:
    def test_a_run_records_the_window_it_ran_in(self) -> None:
        world = World(config=windowed(window("08:00-12:00")))
        world.runner().execute(RunMode.EXECUTE, max_batches=1)
        run = world.audit.runs[-1]
        assert run.finished_at is not None
        assert run.window_outlook == WindowSpan(
            "morning", run.finished_at, datetime(2026, 3, 1, 12, tzinfo=UTC)
        )

    def test_a_run_outside_windows_records_the_next_one(self) -> None:
        world = World(config=windowed(window("10:00-11:00")))
        world.runner().execute(RunMode.EXECUTE, max_batches=None)
        assert world.audit.runs[-1].window_outlook == WindowSpan(
            "morning",
            datetime(2026, 3, 1, 10, tzinfo=UTC),
            datetime(2026, 3, 1, 11, tzinfo=UTC),
        )

    def test_the_outlook_is_recorded_when_the_run_starts(self) -> None:
        world = World(config=windowed(window("08:00-12:00")))
        seen: list[WindowSpan | None] = []
        world.runner().execute(
            RunMode.DRY_RUN,
            max_batches=1,
            on_batch=lambda _: seen.append(world.audit.runs[-1].window_outlook),
        )
        start = datetime(2026, 3, 1, 9, tzinfo=UTC)
        assert seen == [WindowSpan("morning", start, datetime(2026, 3, 1, 12, tzinfo=UTC))]

    def test_no_outlook_without_a_schedule(self) -> None:
        world = World()
        world.runner().execute(RunMode.DRY_RUN, max_batches=1)
        assert world.audit.runs[-1].window_outlook is None


RETRY = Retry("GET /medic/a", 1, "HTTP 503 no server available", 0.5)


class TestRetries:
    def test_retries_during_a_batch_are_kept_in_its_record(self) -> None:
        world = World()
        world.store.before_fetch = lambda _: world.retries.record(RETRY)
        report = world.runner().execute(RunMode.EXECUTE, max_batches=2)
        assert [r.retries for r in report.records] == [(RETRY,), (RETRY,)]
        assert report.retries == 2

    def test_retries_before_the_first_batch_count_for_the_run(self) -> None:
        world = World()
        probe = world.cluster.cluster_health

        def flaky() -> ClusterHealth:
            if world.cluster.calls == 0:
                world.retries.record(RETRY)
            return probe()

        world.cluster.cluster_health = flaky  # type: ignore[method-assign]
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.records[0].retries == ()
        assert report.retries == 1

    def test_the_run_record_keeps_the_count(self) -> None:
        world = World()
        world.store.before_fetch = lambda _: world.retries.record(RETRY)
        world.runner().execute(RunMode.DRY_RUN, max_batches=2)
        (run,) = world.audit.runs
        assert run.retries == 2

    def test_a_failure_that_persists_still_stops_the_run(self) -> None:
        world = World()

        def give_up(_: object) -> None:
            world.retries.record(RETRY)
            raise UnexpectedResponseError("GET /medic/a: HTTP 503 (4 attempts)")

        world.store.before_fetch = give_up
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.stop is not None
        assert report.stop.reason is StopReason.UNEXPECTED_RESPONSE
        assert report.records[0].retries == (RETRY,)


class TestTimes:
    @staticmethod
    def slow(world: World) -> World:
        """Fetch 2 s, purge 1.5 s, index catch-up one 5 s poll, health 0.5 s, append 0.25 s."""
        world.store.before_fetch = lambda _: world.clock.sleep(2.0)
        world.store.before_purge = lambda _: world.clock.sleep(1.5)
        world.monitor.polls_to_catch_up = 1
        probe, append = world.cluster.cluster_health, world.audit.append

        def slow_probe() -> ClusterHealth:
            world.clock.sleep(0.5)
            return probe()

        def slow_append(record: BatchRecord) -> None:
            world.clock.sleep(0.25)
            append(record)

        world.cluster.cluster_health = slow_probe  # type: ignore[method-assign]
        world.audit.append = slow_append  # type: ignore[method-assign]
        return world

    def test_a_batch_records_its_duration_and_where_it_went(self) -> None:
        world = self.slow(World())
        (record,) = world.runner().execute(RunMode.EXECUTE, max_batches=1).records
        assert record.duration_seconds == 9.0
        assert record.phases == PhaseTimes(
            {Phase.FETCH: 2.0, Phase.PURGE: 1.5, Phase.CATCH_UP: 5.0, Phase.HEALTH: 0.5}
        )
        assert record.fetch_seconds == 2.0

    def test_the_run_breakdown_adds_up_to_its_wall_clock_duration(self) -> None:
        world = self.slow(World())
        report = world.runner().execute(RunMode.EXECUTE, max_batches=2)
        timing = report.timing
        assert timing is not None
        assert report.started_at == datetime(2026, 3, 1, 9, 0, tzinfo=UTC)
        assert report.finished_at == report.started_at + timedelta(seconds=timing.wall_seconds)
        assert timing.wall_seconds == 0.5 + 9.25 + 30.0 + 9.25
        assert timing.phases == PhaseTimes(
            {
                Phase.FETCH: 4.0,
                Phase.PURGE: 3.0,
                Phase.CATCH_UP: 10.0,
                Phase.HEALTH: 1.5,
                Phase.PAUSE: 30.0,
                Phase.STATE: 0.5,
            }
        )
        assert timing.phases.total == timing.wall_seconds
        assert timing.per_hour(report.purged) == pytest.approx(3 * 3600 / timing.wall_seconds)

    def test_waiting_for_a_window_is_its_own_phase(self) -> None:
        world = World(config=windowed(window("09:30-10:00")))
        report = world.runner().execute(RunMode.DRY_RUN, max_batches=1, when_closed=WhenClosed.WAIT)
        assert report.timing is not None
        assert report.timing.phases[Phase.WAITING] == 1800.0

    def test_the_run_record_keeps_the_times_and_counts(self) -> None:
        world = self.slow(World())
        report = world.runner().execute(RunMode.EXECUTE, max_batches=2)
        (run,) = world.audit.runs
        assert run.timing == report.timing
        assert (run.batches, run.purged) == (2, 3)


class TestSummaryCounts:
    def test_a_batch_that_ends_in_an_alarm_is_counted(self) -> None:
        world = World()

        def stall_after_first(_: Mapping[DocumentId, tuple[Revision, ...]]) -> None:
            if world.store.purge_calls:
                world.monitor.polls_to_catch_up = None

        world.store.before_purge = stall_after_first
        report = world.runner().execute(RunMode.EXECUTE, max_batches=5)
        assert report.stop is not None
        assert report.stop.reason is StopReason.INDEX_CATCH_UP_TIMEOUT
        assert (report.batches, report.purged) == (2, 3)

    def test_a_batch_whose_record_was_lost_is_still_counted(self) -> None:
        world = World()
        append = world.audit.append

        def lose_second(record: BatchRecord) -> None:
            if record.batch_number == 2:
                raise AuditLogUnavailableError("connection lost")
            append(record)

        world.audit.append = lose_second  # type: ignore[method-assign]
        report = world.runner().execute(RunMode.EXECUTE, max_batches=5)
        assert (len(report.records), report.batches, report.purged) == (1, 2, 3)
        assert report.records_error == "connection lost"

    def test_a_batch_stopped_before_its_purge_is_counted_apart(self) -> None:
        world = World()
        append, observe = world.audit.append, world.monitor.observe
        failing: list[bool] = []

        def after_first(record: BatchRecord) -> None:
            append(record)
            failing.append(True)

        def index_read(indexes: Sequence[WatchedIndex]) -> tuple[IndexState, ...]:
            if failing:
                raise UnexpectedResponseError("GET /medic/_design/medic/_info: HTTP 500")
            return observe(indexes)

        world.audit.append = after_first  # type: ignore[method-assign]
        world.monitor.observe = index_read  # type: ignore[method-assign]
        report = world.runner().execute(RunMode.EXECUTE, max_batches=5)
        assert report.stop is not None
        assert report.stop.reason is StopReason.UNEXPECTED_RESPONSE
        assert (report.batches, report.purged) == (2, 2)
        assert report.batch_results == (
            (BatchResult.PURGED, 1),
            (BatchResult.STOPPED_BEFORE_PURGE, 1),
        )
        assert report.records[1].purge.status is PurgeStatus.NOT_ATTEMPTED


class TestRoundTrips:
    def test_database_info_comes_from_each_index_wait(self) -> None:
        """Besides the sizes read once at the start and once at the end of the run."""
        world = World()
        (record,) = world.execute_batch_once()
        assert world.store.info_calls == SIZE_READINGS + 1 + 2
        assert record.database_before is not None
        assert record.database_after is not None
        assert record.database_before.purge_seq.number == 0
        assert record.database_after.purge_seq.number == 1

    def test_database_after_is_read_right_after_the_purge(self) -> None:
        world = World()
        world.monitor.polls_to_catch_up = 3
        (record,) = world.execute_batch_once()
        assert record.database_after is not None
        assert record.database_after.purge_seq.number == 1
        assert world.store.info_calls == SIZE_READINGS + 1 + 2 + 3


class TestPolling:
    def test_polls_soon_then_less_often(self) -> None:
        world = World(config=settings(polling=PollSchedule(0.5, 5.0, 2.0)))
        world.monitor.polls_to_catch_up = 5
        (record,) = world.execute_batch_once()
        assert world.clock.sleeps[:5] == [0.5, 1.0, 2.0, 4.0, 5.0]
        assert record.catch_up[0].seconds == 12.5

    def test_the_schedule_starts_again_at_each_wait(self) -> None:
        world = World(config=settings(polling=PollSchedule(0.5, 5.0, 2.0)))
        world.monitor.polls_to_catch_up = 2
        world.runner().execute(RunMode.EXECUTE, max_batches=2)
        assert world.clock.sleeps == [0.5, 1.0, 30.0, 0.5, 1.0]


class TestServerPurgeLimits:
    def test_refuses_to_start_a_batch_larger_than_the_server_accepts(self) -> None:
        world = World(config=settings(pace=Pace(BatchSize(3), 0.0, 1)))
        world.store.limits = PurgeLimits(2, 1000)
        report = world.runner().execute(RunMode.EXECUTE, max_batches=5)
        assert report.stop is not None
        assert report.stop.reason is StopReason.BATCH_SIZE_OVER_SERVER_LIMIT
        assert "batch size 3 exceeds the 2 document ids" in report.stop.detail
        assert report.records == ()
        assert world.store.fetch_calls == []
        assert world.store.purge_calls == []

    def test_a_dry_run_refuses_too(self) -> None:
        world = World(config=settings(pace=Pace(BatchSize(3), 0.0, 1)))
        world.store.limits = PurgeLimits(2, 1000)
        report = world.runner().execute(RunMode.DRY_RUN, max_batches=1)
        assert report.stop is not None
        assert report.stop.reason is StopReason.BATCH_SIZE_OVER_SERVER_LIMIT

    def test_every_window_pace_is_checked(self) -> None:
        world = World(config=windowed(window("00:00-23:59", Pace(BatchSize(5), 0, 1))))
        world.store.limits = PurgeLimits(4, 1000)
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.stop is not None
        assert report.stop.reason is StopReason.BATCH_SIZE_OVER_SERVER_LIMIT

    def test_unknown_limits_do_not_stop_a_run(self) -> None:
        world = World(config=settings(pace=Pace(BatchSize(3), 0.0, 1)))
        world.store.limits = PurgeLimits()
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.batches == 1
        assert report.server_limits == PurgeLimits()

    def test_a_purge_over_the_revision_limit_is_sent_in_parts_in_order(self) -> None:
        world = World(config=settings(pace=Pace(BatchSize(3), 0.0, 1)))
        world.store.limits = PurgeLimits(100, 4)
        (record,) = world.execute_batch_once()
        assert [list(call) for call in world.store.purge_calls] == [["a", "b"], ["c"]]
        assert record.purged == ("a", "b", "c")
        assert record.purge.status is PurgeStatus.COMPLETED

    def test_a_failed_part_stops_and_records_only_what_was_purged(self) -> None:
        world = World(config=settings(pace=Pace(BatchSize(3), 0.0, 1)))
        world.store.limits = PurgeLimits(100, 4)

        def fail_second(request: PurgeRequest) -> None:
            if world.store.purge_calls:
                world.store.purge_error = UnexpectedResponseError("HTTP 500")

        world.store.before_purge = fail_second
        (record,) = world.execute_batch_once()
        assert record.purged == ("a", "b")
        assert record.stop is not None
        assert record.stop.reason is StopReason.PURGE_FAILED
        assert world.source.status("document", "a") is OutcomeStatus.PURGED
        assert world.source.status("document", "c") is OutcomeStatus.PENDING


class TestNoPause:
    def test_a_pause_of_zero_runs_batches_back_to_back(self) -> None:
        world = World(config=settings(pace=Pace(BatchSize(2), 0.0, 1)))
        report = world.runner().execute(RunMode.EXECUTE, max_batches=2)
        assert report.batches == 2
        assert 0.0 in world.clock.sleeps


SHARD = "shards/e0000000-ffffffff/medic.1700000000"


def compacting_view(done: int = 10) -> ActiveTask:
    return ActiveTask(
        type="view_compaction",
        database=SHARD,
        design_document="_design/medic-client",
        phase="ids",
        progress=done // 10,
        changes_done=done,
        total_changes=1000,
    )


def compacting_database() -> ActiveTask:
    return ActiveTask(type="database_compaction", database=SHARD, total_changes=1000)


def waiting_for(index: float | None = None, database: float | None = None) -> PurgeSettings:
    def rule(limit: float | None) -> CompactionRule:
        if limit is None:
            return CompactionRule()
        return CompactionRule(CompactionAction.WAIT, limit)

    return settings(
        compaction=CompactionPolicy(index=rule(index), database=rule(database), poll_seconds=30)
    )


class TestCompactions:
    def test_continue_records_compactions_without_extra_requests(self) -> None:
        world = World()
        world.cluster.tasks = (compacting_view(), compacting_database())
        report = world.runner().execute(RunMode.EXECUTE, max_batches=2)
        assert report.stop is not None
        assert report.stop.reason is StopReason.MAX_BATCHES_REACHED
        assert len(world.store.purge_calls) == 2
        assert world.cluster.task_calls == 0
        assert [(s.kind, s.shard) for s in report.compactions] == [
            (CompactionKind.INDEX, SHARD),
            (CompactionKind.DATABASE, SHARD),
        ]
        (run,) = world.audit.runs
        assert run.compactions == report.compactions

    def test_compactions_first_and_last_seen_across_batches(self) -> None:
        world = World()
        world.cluster.tasks = (compacting_view(10),)

        def progress(_: Mapping[DocumentId, tuple[Revision, ...]]) -> None:
            world.cluster.tasks = (compacting_view(500),)

        world.store.before_purge = progress
        start = world.clock.now()
        report = world.runner().execute(RunMode.EXECUTE, max_batches=2)
        (sighting,) = report.compactions
        assert sighting.first_seen == start
        assert sighting.last_seen > start
        assert sighting.changes_done == 500

    def test_wait_until_the_compaction_ends_then_check_health_and_purge(self) -> None:
        world = World(config=waiting_for(index=3600))
        world.cluster.task_script = [(compacting_view(10),), (compacting_view(900),), ()]
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.stop is not None
        assert report.stop.reason is StopReason.MAX_BATCHES_REACHED
        assert len(world.store.purge_calls) == 1
        assert world.clock.sleeps[:4] == [30, 30, 30, 30]
        assert report.timing is not None
        assert report.timing.phases[Phase.WAITING] == 120
        (sighting,) = report.compactions
        assert sighting.changes_done == 900
        assert sighting.seconds_seen == 30

    def test_a_wait_longer_than_the_maximum_stops_normally(self) -> None:
        world = World(config=waiting_for(index=60))
        world.cluster.task_script = [(compacting_view(),)] * 10
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.stop is not None
        assert report.stop.reason is StopReason.COMPACTION_WAIT_EXCEEDED
        assert not report.stop.reason.is_alert
        assert report.stop.detail == (
            "index compaction of _design/medic-client on " + SHARD + " still running "
            "after waiting 60s"
        )
        assert world.store.purge_calls == []
        assert report.records == ()

    def test_each_kind_has_its_own_rule(self) -> None:
        world = World(config=waiting_for(index=60))
        world.cluster.task_script = [(compacting_database(),)] * 10
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.stop is not None
        assert report.stop.reason is StopReason.MAX_BATCHES_REACHED
        assert len(world.store.purge_calls) == 1

        world = World(config=waiting_for(database=60))
        world.cluster.task_script = [(compacting_database(),)] * 10
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.stop is not None
        assert report.stop.reason is StopReason.COMPACTION_WAIT_EXCEEDED
        assert report.stop.detail.startswith("database compaction on ")

    def test_a_compaction_starting_between_batches_holds_the_next_batch(self) -> None:
        world = World(config=waiting_for(index=3600))
        world.cluster.task_script = [(), (compacting_view(),), ()]
        report = world.runner().execute(RunMode.EXECUTE, max_batches=2)
        assert len(world.store.purge_calls) == 2
        assert world.cluster.task_calls == 6
        assert report.timing is not None
        assert report.timing.phases[Phase.WAITING] == 90

    def test_a_gap_between_two_shards_does_not_let_a_batch_in(self) -> None:
        world = World(config=waiting_for(index=3600))
        world.cluster.task_script = [(compacting_view(),), (), (), (compacting_view(),)]
        purges_at_reading: list[int] = []

        def purged(_: Mapping[DocumentId, tuple[Revision, ...]]) -> None:
            purges_at_reading.append(world.cluster.task_calls)

        world.store.before_purge = purged
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert purges_at_reading == [8]
        assert report.timing is not None
        assert report.timing.phases[Phase.WAITING] == 180

    def test_the_run_deadline_ends_a_wait(self) -> None:
        world = World(config=dataclasses.replace(waiting_for(index=36_000), max_run_seconds=100))
        world.cluster.task_script = [(compacting_view(),)] * 100
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.stop is not None
        assert report.stop.reason is StopReason.MAX_DURATION_REACHED
        assert world.store.purge_calls == []

    def test_an_unreadable_task_list_keeps_a_wait_going(self) -> None:
        world = World(config=waiting_for(index=3600))
        busy = UnavailableError("GET /_active_tasks: HTTP 500 (10 attempts)")
        world.cluster.task_script = [(compacting_view(),), busy, (), (), busy]
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.stop is not None
        assert report.stop.reason is StopReason.MAX_BATCHES_REACHED
        assert len(world.store.purge_calls) == 1
        assert report.timing is not None
        assert report.timing.phases[Phase.WAITING] == 210

    def test_an_unreadable_task_list_before_a_batch_starts_a_wait(self) -> None:
        world = World(config=waiting_for(index=3600))
        world.cluster.task_script = [UnavailableError("GET /_active_tasks: HTTP 503")]
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert len(world.store.purge_calls) == 1
        assert report.timing is not None
        assert report.timing.phases[Phase.WAITING] == 90

    def test_a_task_list_that_stays_unreadable_ends_the_run_normally(self) -> None:
        world = World(config=waiting_for(index=60))
        world.cluster.task_error = UnavailableError("GET /_active_tasks: HTTP 500")
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.stop is not None
        assert report.stop.reason is StopReason.COMPACTION_WAIT_EXCEEDED
        assert report.stop.detail == "the running tasks were still unreadable after waiting 60s"
        assert world.store.purge_calls == []

    def test_a_refused_task_list_still_stops_the_run(self) -> None:
        world = World(config=waiting_for(index=60))
        world.cluster.task_script = [
            (compacting_view(),),
            UnexpectedResponseError("GET /_active_tasks: HTTP 401"),
        ]
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.stop is not None
        assert report.stop.reason is StopReason.UNEXPECTED_RESPONSE
        assert world.store.purge_calls == []

    def test_waiting_is_reported(self) -> None:
        world = World(config=waiting_for(index=3600))
        world.cluster.task_script = [(compacting_view(),), ()]
        seen: list[tuple[tuple[ActiveTask, ...], tuple[StalledCompaction, ...]]] = []
        world.runner().execute(
            RunMode.EXECUTE, max_batches=1, on_compaction=lambda *wait: seen.append(wait)
        )
        assert seen == [((compacting_view(),), ())]

    @staticmethod
    def ends(world: World) -> list[CompactionWaitEnd]:
        starts: list[tuple[ActiveTask, ...]] = []
        ends: list[CompactionWaitEnd] = []
        world.runner().execute(
            RunMode.EXECUTE,
            max_batches=1,
            on_compaction=lambda blocking, _: starts.append(blocking),
            on_compaction_end=ends.append,
        )
        assert len(starts) == len(ends)
        return ends

    def test_a_wait_that_lets_the_batch_go_reports_its_end(self) -> None:
        world = World(config=waiting_for(index=3600))
        world.cluster.task_script = [(compacting_view(),), ()]
        assert self.ends(world) == [CompactionWaitEnd(WaitOutcome.RESUMED, 90, 4)]

    def test_a_wait_that_is_exceeded_reports_its_end(self) -> None:
        world = World(config=waiting_for(index=60))
        world.cluster.tasks = (compacting_view(),)
        assert self.ends(world) == [CompactionWaitEnd(WaitOutcome.EXCEEDED, 60, 3)]

    def test_a_wait_cut_short_by_the_deadline_reports_its_end(self) -> None:
        world = World(config=dataclasses.replace(waiting_for(index=36_000), max_run_seconds=60))
        world.cluster.tasks = (compacting_view(),)
        assert self.ends(world) == [CompactionWaitEnd(WaitOutcome.CUT_SHORT, 60, 3)]

    def test_an_interrupted_wait_reports_its_end(self, monkeypatch: pytest.MonkeyPatch) -> None:
        world = World(config=waiting_for(index=3600))
        world.cluster.tasks = (compacting_view(),)

        def interrupt(_: float) -> None:
            raise KeyboardInterrupt

        monkeypatch.setattr(world.clock, "sleep", interrupt)
        ends: list[CompactionWaitEnd] = []
        with pytest.raises(KeyboardInterrupt):
            world.runner().execute(RunMode.EXECUTE, max_batches=1, on_compaction_end=ends.append)
        assert ends == [CompactionWaitEnd(WaitOutcome.CUT_SHORT, 0, 1)]

    def test_no_wait_reports_no_end(self) -> None:
        assert self.ends(World(config=waiting_for(index=3600))) == []


REPORTED = datetime(2026, 3, 1, 22, 0, tzinfo=UTC)


def reported(task: ActiveTask, idle: float) -> ActiveTask:
    """``task`` as the server reports it ``idle`` seconds after its last update."""
    return dataclasses.replace(
        task, updated_on=REPORTED - timedelta(seconds=idle), reported_at=REPORTED
    )


SUSPENDED = reported(compacting_view(400), 7200)


class TestStalledCompactions:
    def test_a_stalled_compaction_does_not_hold_batches(self) -> None:
        world = World(config=waiting_for(index=3600, database=3600))
        world.cluster.tasks = (SUSPENDED,)
        report = world.runner().execute(RunMode.EXECUTE, max_batches=2)
        assert report.stop is not None
        assert report.stop.reason is StopReason.MAX_BATCHES_REACHED
        assert len(world.store.purge_calls) == 2
        assert report.timing is not None
        assert report.timing.phases[Phase.WAITING] == 0
        (sighting,) = report.compactions
        assert sighting.stalled_seconds == 7200
        (run,) = world.audit.runs
        assert run.compactions == report.compactions

    def test_a_stalled_compaction_that_moves_again_holds_the_next_batch(self) -> None:
        world = World(config=waiting_for(index=3600))
        moving = reported(compacting_view(410), 2)
        world.cluster.task_script = [(SUSPENDED,), (moving,), (), (), ()]
        report = world.runner().execute(RunMode.EXECUTE, max_batches=2)
        assert len(world.store.purge_calls) == 2
        assert report.timing is not None
        assert report.timing.phases[Phase.WAITING] == 90
        (sighting,) = report.compactions
        assert sighting.stalled_seconds == 7200

    def test_continue_ignores_nothing_and_reads_no_tasks(self) -> None:
        world = World()
        world.cluster.tasks = (SUSPENDED,)
        stalled: list[tuple[StalledCompaction, ...]] = []
        report = world.runner().execute(
            RunMode.EXECUTE, max_batches=2, on_compaction_stalled=stalled.append
        )
        assert world.cluster.task_calls == 0
        assert stalled == []
        (sighting,) = report.compactions
        assert sighting.stalled_seconds is None

    def test_a_stall_is_reported_once_until_the_compaction_moves(self) -> None:
        world = World(config=waiting_for(index=3600))
        moving = reported(compacting_view(410), 2)
        again = reported(compacting_view(410), 900)
        world.cluster.task_script = [(SUSPENDED,), (SUSPENDED,), (moving,), (again,)]
        stalled: list[tuple[StalledCompaction, ...]] = []
        world.runner().execute(RunMode.EXECUTE, max_batches=3, on_compaction_stalled=stalled.append)
        assert [[(s.task, s.stalled_seconds) for s in each] for each in stalled] == [
            [(SUSPENDED, 7200)],
            [(again, 900)],
        ]

    def test_the_wait_names_the_stalled_compactions_it_ignores(self) -> None:
        world = World(config=waiting_for(index=3600, database=3600))
        busy = reported(compacting_database(), 1)
        world.cluster.task_script = [(SUSPENDED, busy), (SUSPENDED,)]
        starts: list[tuple[tuple[ActiveTask, ...], tuple[StalledCompaction, ...]]] = []
        ends: list[CompactionWaitEnd] = []
        world.runner().execute(
            RunMode.EXECUTE,
            max_batches=1,
            on_compaction=lambda *wait: starts.append(wait),
            on_compaction_end=ends.append,
        )
        ((blocking, ignored),) = starts
        assert blocking == (busy,)
        assert [s.task for s in ignored] == [SUSPENDED]
        (end,) = ends
        assert end.outcome is WaitOutcome.RESUMED
        assert [s.task for s in end.stalled] == [SUSPENDED]


class TestSpace:
    def test_sizes_are_read_at_the_start_and_the_end_of_a_run(self) -> None:
        world = World()
        start_file = world.store.file_bytes
        report = world.runner().execute(RunMode.EXECUTE, max_batches=2)
        assert report.space_start is not None
        assert report.space_end is not None
        assert [s.subject for s in report.space_start.sizes] == [
            "database:medic",
            VIEW.label,
            NOUVEAU.label,
        ]
        database_start, database_end = report.space_start.sizes[0], report.space_end.sizes[0]
        assert database_start.file_bytes == start_file
        assert database_end.active_bytes is not None
        assert database_start.active_bytes is not None
        assert database_end.active_bytes < database_start.active_bytes
        (run,) = world.audit.runs
        assert (run.space_start, run.space_end) == (report.space_start, report.space_end)

    def test_a_dry_run_reads_sizes_too(self) -> None:
        world = World()
        report = world.runner().execute(RunMode.DRY_RUN, max_batches=1)
        assert report.space_start is not None
        assert report.space_end is not None

    def test_an_unreadable_size_never_stops_a_run(self) -> None:
        world = World()
        world.store.info_error = UnexpectedResponseError("_dbs_info: HTTP 500")
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.space_start is None
        assert report.stop is not None
        assert report.stop.reason is StopReason.UNEXPECTED_RESPONSE
        assert report.space_end is None

    def test_a_refused_run_reads_no_size(self) -> None:
        world = World()
        world.store.limits = PurgeLimits(1, 1000)
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.space_start is None
        assert world.store.info_calls == 0


class TestPaceOverride:
    def test_the_given_values_are_used_and_recorded(self) -> None:
        override = PaceOverride(batch_size=3, pause_seconds=0, fetch_concurrency=4)
        world = World(config=settings().paced(override))
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        (record,) = report.records
        assert record.requested == ("a", "b", "c")
        assert record.pace == Pace(BatchSize(3), 0.0, 4)
        assert world.store.fetch_concurrency == [4]
        assert report.paces == (Pace(BatchSize(3), 0.0, 4),)
        assert report.pace_override == override
        (run,) = world.audit.runs
        assert (run.paces, run.pace_override) == (report.paces, override)

    def test_without_options_the_configuration_is_recorded(self) -> None:
        world = World()
        report = world.runner().execute(RunMode.EXECUTE, max_batches=2)
        assert report.paces == (Pace(BatchSize(2), 30.0, 1),)
        assert report.pace_override is None

    def test_the_server_purge_limit_still_applies(self) -> None:
        world = World(config=settings().paced(PaceOverride(batch_size=3)))
        world.store.limits = PurgeLimits(2, 1000)
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.stop is not None
        assert report.stop.reason is StopReason.BATCH_SIZE_OVER_SERVER_LIMIT
        assert world.store.purge_calls == []

    def test_operating_windows_still_apply(self) -> None:
        config = windowed(window("20:00-21:00")).paced(PaceOverride(batch_size=3))
        world = World(config=config)
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.stop is not None
        assert report.stop.reason is StopReason.WINDOW_CLOSED
        assert report.records == ()

    def test_a_window_pace_keeps_what_was_not_given(self) -> None:
        config = windowed(window("08:00-12:00")).paced(PaceOverride(pause_seconds=5))
        world = World(config=config)
        report = world.runner().execute(RunMode.EXECUTE, max_batches=2)
        assert {r.pace for r in report.records} == {Pace(BatchSize(1), 5.0, 2)}
        assert world.clock.sleeps.count(5.0) == 1

    def test_health_thresholds_still_apply(self) -> None:
        world = World(config=settings().paced(PaceOverride(batch_size=3)))
        world.cluster.unreachable = ("couchdb@b",)
        report = world.runner().execute(RunMode.EXECUTE, max_batches=1)
        assert report.stop is not None
        assert report.stop.reason is StopReason.NODE_MISSING
        assert world.store.purge_calls == []
