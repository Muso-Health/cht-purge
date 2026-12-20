from datetime import UTC, datetime

import pytest

from cht_purge.domain.batch import Discarded, DiscardKind
from cht_purge.domain.candidates import Candidate, CandidateCursor, CandidateSlice
from cht_purge.domain.identifiers import CandidateId, DocumentId, DocumentIdTemplate
from cht_purge.domain.outcomes import Outcome, OutcomeStatus, outcomes_for
from cht_purge.domain.targets import Target, blocked_candidates, prerequisite_skipped

NOW = datetime(2026, 3, 1, tzinfo=UTC)
DOCUMENT = Target("document", "medic", DocumentIdTemplate("{candidate_id}"))
INFO = Target(
    "info", "medic-sentinel", DocumentIdTemplate("{candidate_id}-info"), requires="document"
)


class TestTarget:
    def test_names_are_safe(self) -> None:
        with pytest.raises(ValueError, match="target name"):
            Target("bad name", "medic", DocumentIdTemplate("{candidate_id}"))

    def test_cannot_require_itself(self) -> None:
        with pytest.raises(ValueError, match="itself"):
            Target("a", "medic", DocumentIdTemplate("{candidate_id}"), requires="a")

    def test_database_required(self) -> None:
        with pytest.raises(ValueError, match="database"):
            Target("a", "", DocumentIdTemplate("{candidate_id}"))


class TestOrderingRule:
    def test_target_without_prerequisite_never_blocks(self) -> None:
        assert blocked_candidates(DOCUMENT, [Candidate(CandidateId("a"), "p")]) == frozenset()

    @pytest.mark.parametrize(
        ("prerequisite", "blocked"),
        [
            (OutcomeStatus.PURGED, False),
            (OutcomeStatus.ABSENT, False),
            (OutcomeStatus.SKIPPED, False),
            (OutcomeStatus.PENDING, True),
            (None, True),
        ],
    )
    def test_related_document_needs_own_document_purged_or_absent(
        self, prerequisite: OutcomeStatus | None, blocked: bool
    ) -> None:
        candidate = Candidate(CandidateId("a"), "p", prerequisite=prerequisite)
        assert (CandidateId("a") in blocked_candidates(INFO, [candidate])) is blocked

    def test_own_document_skipped_settles_the_related_one(self) -> None:
        skipped = Candidate(CandidateId("a"), "p", prerequisite=OutcomeStatus.SKIPPED)
        purged = Candidate(CandidateId("b"), "p", prerequisite=OutcomeStatus.PURGED)
        assert prerequisite_skipped(INFO, [skipped, purged]) == frozenset({CandidateId("a")})
        assert prerequisite_skipped(DOCUMENT, [skipped]) == frozenset()


class TestCandidateSlice:
    def test_single_partition(self) -> None:
        with pytest.raises(ValueError, match="one partition"):
            CandidateSlice(
                (Candidate(CandidateId("a"), "p1"), Candidate(CandidateId("b"), "p2")),
                CandidateCursor("p2", "1"),
            )

    def test_not_empty_and_capped(self) -> None:
        with pytest.raises(ValueError, match="between 1 and 1000"):
            CandidateSlice((), CandidateCursor("p", "0"))
        many = tuple(Candidate(CandidateId(str(i)), "p") for i in range(1001))
        with pytest.raises(ValueError, match="between 1 and 1000"):
            CandidateSlice(many, CandidateCursor("p", "1001"))

    def test_exposes_partition_and_ids(self) -> None:
        candidates = (Candidate(CandidateId("a"), "p"), Candidate(CandidateId("b"), "p"))
        slice_ = CandidateSlice(candidates, CandidateCursor("p", "2"), offset=0)
        assert slice_.partition == "p"
        assert slice_.ids == ("a", "b")


class TestOutcomesFor:
    def test_maps_every_result_to_a_status(self) -> None:
        outcomes = outcomes_for(
            target=INFO,
            requested=[CandidateId(c) for c in ("p", "m", "d", "i", "r", "s", "b", "dup")],
            purged=[DocumentId("p-info")],
            discarded=[
                Discarded(CandidateId("m"), DocumentId("m-info"), DiscardKind.MISSING),
                Discarded(CandidateId("d"), DocumentId("d-info"), DiscardKind.DELETED),
                Discarded(CandidateId("i"), DocumentId("i-info"), DiscardKind.INELIGIBLE, "why"),
                Discarded(
                    CandidateId("r"), DocumentId("_r"), DiscardKind.RESERVED, "reserved document id"
                ),
                Discarded(
                    CandidateId("s"),
                    DocumentId("s-info"),
                    DiscardKind.PREREQUISITE_SKIPPED,
                    "document skipped by target 'document'",
                ),
                Discarded(CandidateId("b"), DocumentId("b-info"), DiscardKind.BLOCKED),
                Discarded(CandidateId("dup"), DocumentId("dup-info"), DiscardKind.DUPLICATE),
            ],
            run_id="run",
            batch_number=7,
            at=NOW,
        )
        assert [(o.candidate_id, o.status, o.reason) for o in outcomes] == [
            ("p", OutcomeStatus.PURGED, ""),
            ("m", OutcomeStatus.ABSENT, "missing"),
            ("d", OutcomeStatus.ABSENT, "deleted"),
            ("i", OutcomeStatus.SKIPPED, "why"),
            ("r", OutcomeStatus.SKIPPED, "reserved document id"),
            ("s", OutcomeStatus.SKIPPED, "document skipped by target 'document'"),
        ]
        assert all(
            o.target == "info" and o.batch_number == 7 and o.run_id == "run" for o in outcomes
        )

    def test_unconfirmed_documents_stay_pending(self) -> None:
        outcomes = outcomes_for(
            target=DOCUMENT,
            requested=[CandidateId("a"), CandidateId("b")],
            purged=[DocumentId("a")],
            discarded=[],
            run_id="run",
            batch_number=1,
            at=NOW,
        )
        assert [o.candidate_id for o in outcomes] == ["a"]

    def test_outcome_cannot_be_pending(self) -> None:
        with pytest.raises(ValueError, match="pending"):
            Outcome(CandidateId("a"), "document", OutcomeStatus.PENDING, "", "run", 1, NOW)
