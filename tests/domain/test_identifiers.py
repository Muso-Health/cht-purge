import pytest

from cht_purge.domain.identifiers import (
    CandidateId,
    DocumentIdTemplate,
    SequenceNumber,
    is_reserved,
)


class TestDocumentIdTemplate:
    def test_identity_template_returns_candidate_id(self) -> None:
        assert DocumentIdTemplate("{candidate_id}").render(CandidateId("abc")) == "abc"

    def test_template_adds_prefix_and_suffix(self) -> None:
        template = DocumentIdTemplate("report:{candidate_id}-info")
        assert template.render(CandidateId("abc")) == "report:abc-info"

    @pytest.mark.parametrize(
        "template",
        ["", "static", "{candidate_id}{candidate_id}", "{other}", "{candidate_id}-{x}", "{"],
    )
    def test_rejects_invalid_templates(self, template: str) -> None:
        with pytest.raises(ValueError, match="template"):
            DocumentIdTemplate(template)


class TestSequenceNumber:
    def test_parses_clustered_sequence(self) -> None:
        seq = SequenceNumber.parse("1234-g1AAAAJbeJzLYWBg")
        assert seq.number == 1234
        assert seq.raw == "1234-g1AAAAJbeJzLYWBg"

    def test_parses_integer(self) -> None:
        assert SequenceNumber.parse(7).number == 7

    def test_parses_numeric_string(self) -> None:
        assert SequenceNumber.parse("42").number == 42

    @pytest.mark.parametrize("value", ["", "abc-def", "-12-x", None, 1.5, True])
    def test_rejects_malformed_values(self, value: object) -> None:
        with pytest.raises(ValueError, match="sequence"):
            SequenceNumber.parse(value)


def test_reserved_ids() -> None:
    assert is_reserved("_design/medic")
    assert is_reserved("_local/x")
    assert not is_reserved("abc_def")
