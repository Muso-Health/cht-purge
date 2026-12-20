from typing import ClassVar

import pytest

from cht_purge.domain.batch import (
    COUCHDB_PURGE_DEFAULTS,
    MAX_BATCH_SIZE,
    BatchSize,
    DiscardKind,
    PurgeLimits,
    PurgeStatus,
    select_for_purge,
    verify_purge,
)
from cht_purge.domain.documents import Leaf, StoredDocument
from cht_purge.domain.eligibility import EligibilityPolicy, FieldEquals
from cht_purge.domain.identifiers import CandidateId, DocumentId, DocumentIdTemplate, Revision

POLICY = EligibilityPolicy((FieldEquals("type", "data_record"),))
IDENTITY = DocumentIdTemplate("{candidate_id}")


def doc(doc_id: str, body: dict[str, object], *, deleted: bool = False) -> StoredDocument:
    return StoredDocument(
        DocumentId(doc_id),
        (Leaf(Revision("1-a"), deleted, body), Leaf(Revision("2-b"), True, {})),
    )


class TestBatchSize:
    def test_hard_cap_is_one_thousand(self) -> None:
        assert MAX_BATCH_SIZE == 1000
        assert BatchSize(1000).value == 1000

    @pytest.mark.parametrize("value", [0, -1, 1001])
    def test_rejects_out_of_range(self, value: int) -> None:
        with pytest.raises(ValueError, match="between 1 and 1000"):
            BatchSize(value)


def request(*revisions: int) -> dict[DocumentId, tuple[Revision, ...]]:
    return {
        DocumentId(f"d{i}"): tuple(Revision(f"{r}-{i}") for r in range(1, count + 1))
        for i, count in enumerate(revisions)
    }


class TestPurgeLimits:
    def test_couchdb_defaults(self) -> None:
        assert PurgeLimits(100, 1000) == COUCHDB_PURGE_DEFAULTS

    def test_refuses_a_batch_larger_than_the_server_accepts(self) -> None:
        refusal = PurgeLimits(100, 1000).refuses(250)
        assert refusal is not None
        assert "250" in refusal
        assert "max_document_id_number" in refusal
        assert PurgeLimits(500, 1000).refuses(250) is None

    def test_an_unknown_limit_refuses_nothing(self) -> None:
        assert PurgeLimits().refuses(1000) is None

    def test_a_request_within_the_limits_is_sent_whole(self) -> None:
        whole = request(1, 2, 1)
        assert PurgeLimits(100, 1000).split(whole) == (whole,)
        assert PurgeLimits().split(whole) == (whole,)

    def test_a_request_over_the_revision_limit_is_split_in_order(self) -> None:
        whole = request(2, 2, 2, 1)
        parts = PurgeLimits(100, 4).split(whole)
        assert [list(part) for part in parts] == [["d0", "d1"], ["d2", "d3"]]
        assert {k: v for part in parts for k, v in part.items()} == whole

    def test_a_request_over_the_id_limit_is_split(self) -> None:
        parts = PurgeLimits(2, None).split(request(1, 1, 1, 1, 1))
        assert [len(part) for part in parts] == [2, 2, 1]

    def test_a_document_over_the_revision_limit_goes_alone(self) -> None:
        parts = PurgeLimits(100, 3).split(request(1, 5, 1))
        assert [list(part) for part in parts] == [["d0"], ["d1"], ["d2"]]

    def test_limits_must_be_positive(self) -> None:
        with pytest.raises(ValueError, match="positive"):
            PurgeLimits(0, 10)


class TestSelectForPurge:
    def test_keeps_eligible_and_explains_each_discard(self) -> None:
        candidates = [CandidateId(c) for c in ("keep", "gone", "deleted", "person")]
        fetched = {
            DocumentId("keep"): doc("keep", {"type": "data_record"}),
            DocumentId("gone"): None,
            DocumentId("deleted"): doc("deleted", {}, deleted=True),
            DocumentId("person"): doc("person", {"type": "person"}),
        }

        selection = select_for_purge(candidates, IDENTITY, fetched, POLICY)

        assert [d.id for d in selection.to_purge] == ["keep"]
        assert [(d.candidate_id, d.kind) for d in selection.discarded] == [
            ("gone", DiscardKind.MISSING),
            ("deleted", DiscardKind.DELETED),
            ("person", DiscardKind.INELIGIBLE),
        ]
        assert (
            selection.discarded[2].detail
            == "rev 1-a: field 'type' is 'person', expected 'data_record'"
        )

    def test_purge_request_lists_every_leaf_revision(self) -> None:
        fetched = {DocumentId("keep"): doc("keep", {"type": "data_record"})}
        selection = select_for_purge([CandidateId("keep")], IDENTITY, fetched, POLICY)
        assert selection.purge_request() == {DocumentId("keep"): (Revision("1-a"), Revision("2-b"))}

    def test_maps_candidates_through_template(self) -> None:
        template = DocumentIdTemplate("{candidate_id}-info")
        fetched = {DocumentId("x-info"): doc("x-info", {"type": "data_record"})}
        selection = select_for_purge([CandidateId("x")], template, fetched, POLICY)
        assert [d.id for d in selection.to_purge] == ["x-info"]

    def test_document_absent_from_fetch_result_counts_as_missing(self) -> None:
        selection = select_for_purge([CandidateId("x")], IDENTITY, {}, POLICY)
        assert selection.discarded[0].kind is DiscardKind.MISSING

    def test_reserved_ids_are_never_purged(self) -> None:
        design = StoredDocument(
            DocumentId("_design/medic"), (Leaf(Revision("1-a"), False, {"type": "data_record"}),)
        )
        fetched = {DocumentId("_design/medic"): design}
        template = DocumentIdTemplate("_design/{candidate_id}")
        selection = select_for_purge([CandidateId("medic")], template, fetched, POLICY)
        assert selection.to_purge == ()
        assert selection.discarded[0].kind is DiscardKind.RESERVED

    def test_duplicate_candidates_are_purged_once(self) -> None:
        fetched = {DocumentId("a"): doc("a", {"type": "data_record"})}
        selection = select_for_purge(
            [CandidateId("a"), CandidateId("a")], IDENTITY, fetched, POLICY
        )
        assert len(selection.to_purge) == 1
        assert selection.discarded[0].kind is DiscardKind.DUPLICATE


class TestVerifyPurge:
    requested: ClassVar[dict[DocumentId, tuple[Revision, ...]]] = {
        DocumentId("a"): (Revision("1-a"),),
        DocumentId("b"): (Revision("1-b"), Revision("2-b")),
    }

    def test_complete_when_every_revision_is_purged(self) -> None:
        verification = verify_purge(self.requested, dict(self.requested))
        assert verification.status is PurgeStatus.COMPLETED
        assert verification.not_purged == ()

    def test_partial_when_an_id_is_missing(self) -> None:
        verification = verify_purge(self.requested, {DocumentId("a"): (Revision("1-a"),)})
        assert verification.status is PurgeStatus.PARTIAL
        assert verification.not_purged == (DocumentId("b"),)

    def test_partial_when_a_revision_is_missing(self) -> None:
        verification = verify_purge(
            self.requested,
            {DocumentId("a"): (Revision("1-a"),), DocumentId("b"): (Revision("1-b"),)},
        )
        assert verification.status is PurgeStatus.PARTIAL
        assert verification.not_purged == (DocumentId("b"),)

    def test_purged_lists_confirmed_ids_only(self) -> None:
        verification = verify_purge(self.requested, {DocumentId("a"): (Revision("1-a"),)})
        assert verification.purged == (DocumentId("a"),)
