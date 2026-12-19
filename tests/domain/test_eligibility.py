from datetime import UTC, datetime

import pytest

from cht_purge.domain.documents import Leaf, StoredDocument
from cht_purge.domain.eligibility import (
    DateBefore,
    DateFormat,
    EligibilityPolicy,
    FieldEquals,
    FieldIn,
)
from cht_purge.domain.identifiers import DocumentId, Revision

BOUNDARY = datetime(2021, 1, 1, tzinfo=UTC)
JAN_2020_MS = int(datetime(2020, 1, 1, tzinfo=UTC).timestamp() * 1000)
JAN_2022_MS = int(datetime(2022, 1, 1, tzinfo=UTC).timestamp() * 1000)


def document(*bodies: dict[str, object], deleted: tuple[bool, ...] = ()) -> StoredDocument:
    flags = deleted or tuple(False for _ in bodies)
    leaves = tuple(
        Leaf(Revision(f"{i + 1}-r"), flag, body)
        for i, (body, flag) in enumerate(zip(bodies, flags, strict=True))
    )
    return StoredDocument(DocumentId("doc"), leaves)


class TestFieldEquals:
    def test_matches_equal_value(self) -> None:
        assert FieldEquals("type", "data_record").check({"type": "data_record"}) is None

    def test_reports_different_value(self) -> None:
        reason = FieldEquals("type", "data_record").check({"type": "person"})
        assert reason == "field 'type' is 'person', expected 'data_record'"

    def test_reports_missing_field(self) -> None:
        assert FieldEquals("type", "x").check({}) == "field 'type' is missing"

    def test_resolves_dotted_path(self) -> None:
        assert (
            FieldEquals("fields.patient.sex", "f").check({"fields": {"patient": {"sex": "f"}}})
            is None
        )

    def test_does_not_confuse_bool_with_int(self) -> None:
        assert FieldEquals("flag", 1).check({"flag": True}) is not None

    def test_path_through_non_object_is_missing(self) -> None:
        assert FieldEquals("a.b", 1).check({"a": 5}) == "field 'a.b' is missing"


class TestFieldIn:
    def test_matches_member(self) -> None:
        assert FieldIn("form", ("a", "b")).check({"form": "b"}) is None

    def test_reports_non_member(self) -> None:
        assert (
            FieldIn("form", ("a", "b")).check({"form": "c"})
            == "field 'form' is 'c', not in ['a', 'b']"
        )

    def test_requires_values(self) -> None:
        with pytest.raises(ValueError, match="at least one value"):
            FieldIn("form", ())


class TestDateBefore:
    def test_epoch_millis_before_boundary(self) -> None:
        rule = DateBefore("reported_date", BOUNDARY, DateFormat.EPOCH_MILLIS)
        assert rule.check({"reported_date": JAN_2020_MS}) is None

    def test_epoch_millis_after_boundary(self) -> None:
        rule = DateBefore("reported_date", BOUNDARY, DateFormat.EPOCH_MILLIS)
        reason = rule.check({"reported_date": JAN_2022_MS})
        assert (
            reason == "field 'reported_date' is 2022-01-01T00:00:00+00:00, "
            "not before 2021-01-01T00:00:00+00:00"
        )

    def test_boundary_itself_is_not_before(self) -> None:
        rule = DateBefore("d", BOUNDARY, DateFormat.EPOCH_SECONDS)
        assert rule.check({"d": int(BOUNDARY.timestamp())}) is not None

    def test_iso_string(self) -> None:
        rule = DateBefore("d", BOUNDARY, DateFormat.ISO8601)
        assert rule.check({"d": "2020-06-30T10:00:00Z"}) is None
        assert rule.check({"d": "2020-06-30"}) is None

    def test_naive_iso_is_read_as_utc(self) -> None:
        rule = DateBefore("d", BOUNDARY, DateFormat.ISO8601)
        assert rule.check({"d": "2020-12-31T23:59:59"}) is None

    def test_unparseable_value_is_reported(self) -> None:
        rule = DateBefore("d", BOUNDARY, DateFormat.EPOCH_MILLIS)
        assert (
            rule.check({"d": "yesterday"})
            == "field 'd' is not a valid epoch_millis date: 'yesterday'"
        )
        assert DateBefore("d", BOUNDARY, DateFormat.ISO8601).check({"d": 5}) is not None

    def test_bool_is_not_a_timestamp(self) -> None:
        rule = DateBefore("d", BOUNDARY, DateFormat.EPOCH_SECONDS)
        assert rule.check({"d": True}) is not None

    def test_boundary_must_be_timezone_aware(self) -> None:
        with pytest.raises(ValueError, match="timezone"):
            DateBefore("d", datetime(2021, 1, 1), DateFormat.ISO8601)


class TestEligibilityPolicy:
    policy = EligibilityPolicy(
        (
            FieldEquals("type", "data_record"),
            DateBefore("reported_date", BOUNDARY, DateFormat.EPOCH_MILLIS),
        )
    )

    def test_requires_at_least_one_rule(self) -> None:
        with pytest.raises(ValueError, match="at least one rule"):
            EligibilityPolicy(())

    def test_eligible_when_all_rules_pass(self) -> None:
        verdict = self.policy.evaluate(
            document({"type": "data_record", "reported_date": JAN_2020_MS})
        )
        assert verdict.eligible
        assert verdict.reason is None

    def test_first_failing_rule_is_the_reason(self) -> None:
        verdict = self.policy.evaluate(document({"type": "person", "reported_date": JAN_2022_MS}))
        assert not verdict.eligible
        assert verdict.reason == "rev 1-r: field 'type' is 'person', expected 'data_record'"

    def test_every_live_conflict_must_pass(self) -> None:
        verdict = self.policy.evaluate(
            document(
                {"type": "data_record", "reported_date": JAN_2020_MS},
                {"type": "data_record", "reported_date": JAN_2022_MS},
            )
        )
        assert not verdict.eligible
        assert verdict.reason is not None
        assert verdict.reason.startswith("rev 2-r:")

    def test_deleted_leaves_are_not_evaluated(self) -> None:
        verdict = self.policy.evaluate(
            document(
                {"type": "data_record", "reported_date": JAN_2020_MS},
                {},
                deleted=(False, True),
            )
        )
        assert verdict.eligible
