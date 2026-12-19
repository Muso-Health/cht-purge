from datetime import UTC, datetime, timedelta, timezone

import pytest

from cht_purge.domain.audit import BatchRecord, PurgeOutcome
from cht_purge.domain.batch import Discarded, DiscardKind, PurgeStatus
from cht_purge.domain.candidates import Candidate, CandidateCursor
from cht_purge.domain.identifiers import CandidateId, DocumentId, DocumentIdTemplate, Revision
from cht_purge.domain.run import RunMode
from cht_purge.domain.verification import (
    CheckSlice,
    Finding,
    FindingStatus,
    Presence,
    Repair,
    RepairStatus,
    SampleSpec,
    Sampling,
    VerificationPass,
    VerificationScope,
    check_presence,
    repairs_of,
    resolve_sampling,
)

T0 = datetime(2026, 3, 1, 9, 0, tzinfo=UTC)
INFO = DocumentIdTemplate("{candidate_id}-info")


def candidates(*ids: str, partition: str = "2019") -> tuple[Candidate, ...]:
    return tuple(Candidate(CandidateId(i), partition) for i in ids)


class TestScope:
    def test_everything_by_default(self) -> None:
        scope = VerificationScope()
        assert scope.everything
        assert scope.key == "partitions=*;after=*;before=*;sample=all"

    def test_the_key_ignores_order_and_repeats(self) -> None:
        one = VerificationScope(partitions=("2020", "2019", "2020"))
        two = VerificationScope(partitions=("2019", "2020"))
        assert one == two
        assert one.key == "partitions=2019,2020;after=*;before=*;sample=all"

    def test_the_key_names_times_and_sample(self) -> None:
        scope = VerificationScope(
            purged_after=T0, purged_before=T0 + timedelta(days=1), sample=SampleSpec(size=500)
        )
        assert scope.key == (
            "partitions=*;after=2026-03-01T09:00:00+00:00;before=2026-03-02T09:00:00+00:00;"
            "sample=size:500"
        )
        assert not scope.everything

    def test_covers(self) -> None:
        scope = VerificationScope(partitions=("2019",), purged_before=T0)
        assert scope.covers("2019", T0 - timedelta(seconds=1))
        assert not scope.covers("2019", T0)
        assert not scope.covers("2020", T0 - timedelta(days=1))
        assert VerificationScope(purged_after=T0).covers("x", T0)

    @pytest.mark.parametrize(
        ("kwargs", "message"),
        [
            ({"purged_after": T0, "purged_before": T0}, "before"),
            ({"purged_after": datetime(2026, 1, 1)}, "time zone"),
            ({"partitions": ("",)}, "partition"),
        ],
    )
    def test_invalid_scopes(self, kwargs: dict[str, object], message: str) -> None:
        with pytest.raises(ValueError, match=message):
            VerificationScope(**kwargs)  # type: ignore[arg-type]

    @pytest.mark.parametrize(
        "kwargs", [{}, {"percent": 0}, {"percent": 101}, {"size": 0}, {"percent": 5, "size": 3}]
    )
    def test_a_sample_is_a_size_or_a_percentage(self, kwargs: dict[str, float]) -> None:
        with pytest.raises(ValueError, match="sample"):
            SampleSpec(**kwargs)  # type: ignore[arg-type]


class TestSampling:
    def test_everything_needs_no_sampling(self) -> None:
        assert resolve_sampling(VerificationScope(), population=10, seed=1) is None

    def test_a_percentage_is_a_fraction_without_limit(self) -> None:
        scope = VerificationScope(sample=SampleSpec(percent=5))
        assert resolve_sampling(scope, population=0, seed=7) == Sampling(0.05, 7, None)

    def test_a_size_is_a_fraction_of_the_population_with_a_limit(self) -> None:
        scope = VerificationScope(sample=SampleSpec(size=250))
        assert resolve_sampling(scope, population=1000, seed=7) == Sampling(0.25, 7, 250)
        assert resolve_sampling(scope, population=100, seed=7) == Sampling(1.0, 7, 250)
        assert resolve_sampling(scope, population=0, seed=7) == Sampling(1.0, 7, 250)

    def test_fraction_bounds(self) -> None:
        with pytest.raises(ValueError, match="fraction"):
            Sampling(0.0, 1, None)


class TestCheckPresence:
    def test_absent_and_reappeared(self) -> None:
        found = check_presence(
            candidates("a", "b", "c"),
            INFO,
            {
                DocumentId("a-info"): None,
                DocumentId("b-info"): Presence(Revision("1-b"), deleted=False),
                DocumentId("c-info"): Presence(Revision("2-c"), deleted=True),
            },
            T0,
        )
        assert found == (
            Finding(
                CandidateId("a"),
                "2019",
                DocumentId("a-info"),
                FindingStatus.ABSENT,
                None,
                False,
                T0,
            ),
            Finding(
                CandidateId("b"),
                "2019",
                DocumentId("b-info"),
                FindingStatus.REAPPEARED,
                Revision("1-b"),
                False,
                T0,
            ),
            Finding(
                CandidateId("c"),
                "2019",
                DocumentId("c-info"),
                FindingStatus.REAPPEARED,
                Revision("2-c"),
                True,
                T0,
            ),
        )

    def test_every_document_must_be_reported(self) -> None:
        with pytest.raises(ValueError, match="a-info"):
            check_presence(candidates("a"), INFO, {}, T0)

    def test_a_reappeared_finding_names_its_revision(self) -> None:
        with pytest.raises(ValueError, match="revision"):
            Finding(
                CandidateId("a"), "p", DocumentId("a"), FindingStatus.REAPPEARED, None, False, T0
            )


def repair_record(mode: RunMode = RunMode.EXECUTE) -> BatchRecord:
    return BatchRecord(
        run_id="r",
        mode=mode,
        partition="2019",
        batch_number=1,
        offset=None,
        consumed=3,
        started_at=T0,
        finished_at=T0,
        source_fingerprint="f",
        requested=(CandidateId("a"), CandidateId("b"), CandidateId("c")),
        purged=(DocumentId("a-info"),),
        discarded=(
            Discarded(
                CandidateId("b"),
                DocumentId("b-info"),
                DiscardKind.INELIGIBLE,
                "field 'type' is 'person'",
            ),
        ),
        purge=PurgeOutcome(PurgeStatus.PARTIAL, 201, 1.0, ""),
        database_before=None,
        database_after=None,
        catch_up=(),
        health=None,
        stop=None,
    )


class TestRepairs:
    def test_purged_are_repaired_and_discarded_are_left_alone(self) -> None:
        assert repairs_of(repair_record(), INFO, T0) == (
            Repair(CandidateId("a"), RepairStatus.REPAIRED, "", T0),
            Repair(
                CandidateId("b"),
                RepairStatus.LEFT_ALONE,
                "ineligible: field 'type' is 'person'",
                T0,
            ),
        )

    def test_a_dry_run_repairs_nothing(self) -> None:
        assert repairs_of(repair_record(RunMode.DRY_RUN), INFO, T0) == ()


def a_pass(**changes: object) -> VerificationPass:
    base = VerificationPass("p1", "info", VerificationScope(), None, T0)
    return base.replace(**changes)


class TestPass:
    def test_advance_counts_and_moves_the_cursor(self) -> None:
        reappeared = Finding(
            CandidateId("b"),
            "2019",
            DocumentId("b"),
            FindingStatus.REAPPEARED,
            Revision("1-b"),
            False,
            T0,
        )
        absent = Finding(
            CandidateId("a"), "2019", DocumentId("a"), FindingStatus.ABSENT, None, False, T0
        )
        cursor = CandidateCursor("2019", "b")
        moved = a_pass().advance((absent, reappeared), cursor, "bulk")
        assert (moved.checked, moved.reappeared, moved.absent) == (2, 1, 1)
        assert moved.cursor == cursor
        assert moved.check_method == "bulk"
        assert moved.open_reappeared == 1

    def test_repairs_close_reappeared_findings(self) -> None:
        verification = a_pass(checked=5, reappeared=3).apply_repairs(
            (
                Repair(CandidateId("a"), RepairStatus.REPAIRED, "", T0),
                Repair(CandidateId("b"), RepairStatus.LEFT_ALONE, "ineligible", T0),
            )
        )
        assert (verification.repaired, verification.left_alone) == (1, 1)
        assert verification.open_reappeared == 1

    def test_finish(self) -> None:
        finished = a_pass().finish(T0)
        assert finished.complete
        with pytest.raises(ValueError, match="complete"):
            finished.advance((), CandidateCursor("2019", "a"), "bulk")

    def test_a_sample_limit_bounds_what_is_left(self) -> None:
        sampled = a_pass(sampling=Sampling(0.5, 1, 10), checked=7)
        assert sampled.remaining(500) == 3
        assert not sampled.sample_exhausted
        assert sampled.replace(checked=10).sample_exhausted
        assert a_pass(checked=7).remaining(500) == 500

    def test_the_seed_of_a_pass_is_stable(self) -> None:
        assert VerificationPass.seed_for("p1") == VerificationPass.seed_for("p1")
        assert VerificationPass.seed_for("p1") != VerificationPass.seed_for("p2")
        assert 0 <= VerificationPass.seed_for("p1") < 2**31


class TestCheckSlice:
    def test_one_partition_and_bounded(self) -> None:
        cursor = CandidateCursor("2019", "b")
        assert CheckSlice(candidates("a", "b"), cursor).partition == "2019"
        with pytest.raises(ValueError, match="partition"):
            CheckSlice(candidates("a") + candidates("b", partition="2020"), cursor)
        with pytest.raises(ValueError, match="between"):
            CheckSlice((), cursor)


def test_scope_times_are_kept_in_utc() -> None:
    local = datetime(2026, 3, 1, 12, 0, tzinfo=timezone(timedelta(hours=3)))
    scope = VerificationScope(purged_after=local)
    assert scope.purged_after is not None
    assert scope.purged_after.utcoffset() == timedelta(0)
    assert scope.key == VerificationScope(purged_after=local.astimezone(UTC)).key
