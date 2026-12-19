from datetime import UTC, datetime, timedelta

import pytest

from cht_purge.application.ports import AuditLogBusyError, UnexpectedResponseError
from cht_purge.application.settings import VerificationSettings
from cht_purge.domain.batch import BatchSize
from cht_purge.domain.documents import Leaf, StoredDocument
from cht_purge.domain.health import ProbeSample
from cht_purge.domain.identifiers import DocumentId, Revision
from cht_purge.domain.pace import Pace
from cht_purge.domain.run import RunMode
from cht_purge.domain.schedule import Schedule, TimeRange, Weekday, Window
from cht_purge.domain.stop import StopReason
from cht_purge.domain.verification import (
    FindingStatus,
    SampleSpec,
    VerificationScope,
)

from .world import World, settings

EVERYTHING = VerificationScope()
PACE = Pace(BatchSize(2), 30.0, 1)


def purged_world(**kwargs: object) -> World:
    world = World(**kwargs)  # type: ignore[arg-type]
    world.runner().execute(RunMode.EXECUTE, max_batches=None)
    world.clock.sleeps.clear()
    return world


def reappear(world: World, doc_id: str, revision: str = "1-back") -> None:
    world.store.write(
        StoredDocument(
            DocumentId(doc_id), (Leaf(Revision(revision), False, {"type": "data_record"}),)
        )
    )


class TestFullPass:
    def test_every_purged_candidate_still_absent(self) -> None:
        world = purged_world()
        report = world.verifier().execute(EVERYTHING)

        assert report.stop is not None
        assert report.stop.reason is StopReason.CANDIDATES_EXHAUSTED
        verification = report.verification
        assert verification is not None
        assert verification.complete
        assert (verification.checked, verification.reappeared) == (5, 0)
        assert [len(b.findings) for b in report.batches] == [3, 2]
        assert world.store.presence_calls == [["a", "b", "c"], ["d", "e"]]

    def test_read_only(self) -> None:
        world = purged_world()
        purges, fetches = len(world.store.purge_calls), len(world.store.fetch_calls)
        reappear(world, "b")
        world.verifier().execute(EVERYTHING)
        assert len(world.store.purge_calls) == purges
        assert len(world.store.fetch_calls) == fetches

    def test_reports_a_reappeared_document_with_revision_and_time(self) -> None:
        world = purged_world()
        reappear(world, "d", "7-again")
        report = world.verifier().execute(EVERYTHING)

        verification = report.verification
        assert verification is not None
        assert (verification.checked, verification.reappeared, verification.absent) == (5, 1, 4)
        (finding,) = world.verification_log.findings
        assert finding.candidate_id == "d"
        assert finding.status is FindingStatus.REAPPEARED
        assert finding.revision == "7-again"
        assert finding.checked_at == world.clock.now() - timedelta(seconds=2.0)

    def test_pauses_after_each_check_with_the_verification_pace(self) -> None:
        world = purged_world()
        world.verifier().execute(EVERYTHING, max_batches=1)
        assert world.clock.sleeps == []
        world.verifier().execute(EVERYTHING)
        assert world.clock.sleeps == [2.0]

    def test_checks_only_purged_candidates(self) -> None:
        world = purged_world(documents=[])
        report = world.verifier().execute(EVERYTHING)
        assert report.verification is not None
        assert report.verification.checked == 0
        assert world.store.presence_calls == []

    def test_records_the_run(self) -> None:
        world = purged_world()
        reappear(world, "a")
        report = world.verifier().execute(EVERYTHING)
        (run,) = world.verification_log.runs
        assert run.run_id == report.run_id
        assert run.finished_at is not None
        assert run.stop is not None
        assert run.stop.reason is StopReason.CANDIDATES_EXHAUSTED
        assert (run.checked, run.reappeared) == (5, 1)


class TestScope:
    def test_partitions(self) -> None:
        world = purged_world()
        world.verifier().execute(VerificationScope(partitions=("2020",)))
        assert world.store.presence_calls == [["d", "e"]]

    def test_purge_time(self) -> None:
        world = World(config=settings())
        world.runner().execute(RunMode.EXECUTE, max_batches=1)
        boundary = world.clock.now() + timedelta(seconds=1)
        world.clock.sleep(60)
        world.runner().execute(RunMode.EXECUTE, max_batches=None)

        world.verifier().execute(VerificationScope(purged_before=boundary))
        assert world.store.presence_calls == [["a", "b"]]
        world.store.presence_calls.clear()
        world.verifier().execute(VerificationScope(purged_after=boundary))
        assert world.store.presence_calls == [["c"], ["d", "e"]]

    def test_a_percentage_sample_is_stable_for_its_pass(self) -> None:
        ids = [f"c{i:03d}" for i in range(200)]
        world = World(partitions={"2019": ids}, documents=[])
        world.mark_purged(ids)
        world.verification_settings = VerificationSettings(check_size=8, pause_seconds=2.0)
        scope = VerificationScope(sample=SampleSpec(percent=10))
        first = world.verifier().execute(scope, max_batches=1)
        assert first.verification is not None
        sampled = {c for call in world.store.presence_calls for c in call}
        assert first.verification.checked == len(sampled) == 8
        assert first.verification.sampling is not None
        world.store.presence_calls.clear()
        rest = world.verifier().execute(scope)
        later = {c for call in world.store.presence_calls for c in call}
        assert not sampled & later
        assert rest.verification is not None
        assert rest.verification.checked == len(sampled | later)
        assert 8 < rest.verification.checked < 40

    def test_a_sized_sample_is_spread_over_the_scope_and_capped(self) -> None:
        ids = [f"c{i:04d}" for i in range(1000)]
        world = World(partitions={"2019": ids}, documents=[])
        world.mark_purged(ids)
        report = world.verifier().execute(VerificationScope(sample=SampleSpec(size=50)))
        verification = report.verification
        assert verification is not None
        assert verification.sampling is not None
        assert verification.sampling.fraction == 0.05
        assert 25 < verification.checked <= 50
        assert verification.complete
        assert report.stop is not None
        assert report.stop.reason is StopReason.CANDIDATES_EXHAUSTED

    def test_a_sample_larger_than_the_scope_checks_everything(self) -> None:
        world = purged_world()
        report = world.verifier().execute(VerificationScope(sample=SampleSpec(size=40)))
        assert report.verification is not None
        assert report.verification.checked == 5


class TestResume:
    def test_continues_after_the_last_check(self) -> None:
        world = purged_world()
        first = world.verifier().execute(EVERYTHING, max_batches=1)
        assert first.stop is not None
        assert first.stop.reason is StopReason.MAX_BATCHES_REACHED
        second = world.verifier().execute(EVERYTHING)
        assert second.resumed
        assert world.store.presence_calls == [["a", "b", "c"], ["d", "e"]]
        assert second.verification is not None
        assert second.verification.pass_id == first.verification.pass_id  # type: ignore[union-attr]
        assert second.verification.checked == 5

    def test_a_complete_pass_is_not_repeated_unless_asked(self) -> None:
        world = purged_world()
        world.verifier().execute(EVERYTHING)
        again = world.verifier().execute(EVERYTHING)
        assert again.already_complete
        assert again.run_id is None
        assert len(world.store.presence_calls) == 2
        fresh = world.verifier().execute(EVERYTHING, new_pass=True)
        assert fresh.verification is not None
        assert fresh.verification.pass_id != again.verification.pass_id  # type: ignore[union-attr]
        assert fresh.verification.checked == 5

    def test_another_scope_is_another_pass(self) -> None:
        world = purged_world()
        world.verifier().execute(EVERYTHING, max_batches=1)
        other = world.verifier().execute(VerificationScope(partitions=("2019",)))
        assert not other.resumed
        assert len(world.verification_log.passes) == 2

    def test_unfinished_runs_are_closed_as_abandoned(self) -> None:
        world = purged_world()
        world.verification_log.fail_finish = True
        world.verifier().execute(EVERYTHING, max_batches=1)
        world.verification_log.fail_finish = False
        report = world.verifier().execute(EVERYTHING)
        assert len(report.abandoned) == 1
        assert world.verification_log.runs[0].stop is not None
        assert world.verification_log.runs[0].stop.reason is StopReason.ABANDONED


class TestSafety:
    def test_holds_the_target(self) -> None:
        world = purged_world()
        world.audit.locked = True
        with pytest.raises(AuditLogBusyError):
            world.verifier().execute(EVERYTHING)

    def test_waits_for_an_operating_window(self) -> None:
        night = Window("night", frozenset(Weekday), TimeRange.parse("22:00-23:00"), PACE)
        world = purged_world()
        world.config = settings(schedule=Schedule(UTC, (night,)))
        report = world.verifier().execute(EVERYTHING)
        assert report.stop is not None
        assert report.stop.reason is StopReason.WINDOW_CLOSED
        assert world.store.presence_calls == []

    def test_stops_before_checking_when_unhealthy(self) -> None:
        world = purged_world()
        world.application.samples = (ProbeSample("/api/info", 5000.0, True, "slow"),)
        report = world.verifier().execute(EVERYTHING)
        assert report.stop is not None
        assert report.stop.reason is StopReason.APPLICATION_SLOW
        assert world.store.presence_calls == []

    def test_stops_after_a_check_that_left_the_application_unhealthy(self) -> None:
        world = purged_world()

        def slow_down(_: object) -> None:
            world.application.samples = (ProbeSample("/api/info", 5000.0, True, "slow"),)

        world.store.before_presence = slow_down
        report = world.verifier().execute(EVERYTHING)
        assert report.stop is not None
        assert report.stop.reason is StopReason.APPLICATION_SLOW
        assert len(report.batches) == 1
        assert report.batches[0].stop is not None
        assert report.verification is not None
        assert report.verification.checked == 3

    def test_an_unexpected_response_stops_without_advancing(self) -> None:
        world = purged_world()
        world.store.presence_error = UnexpectedResponseError("HTTP 500")
        report = world.verifier().execute(EVERYTHING)
        assert report.stop is not None
        assert report.stop.reason is StopReason.UNEXPECTED_RESPONSE
        assert report.verification is not None
        assert report.verification.checked == 0
        assert report.verification.cursor is None


def test_verification_settings_bounds() -> None:
    with pytest.raises(ValueError, match="check_size"):
        VerificationSettings(check_size=1001, pause_seconds=1.0)
    with pytest.raises(ValueError, match="pause"):
        VerificationSettings(check_size=10, pause_seconds=-1.0)


def test_clock_start() -> None:
    assert World().clock.now() == datetime(2026, 3, 1, 9, 0, tzinfo=UTC)
