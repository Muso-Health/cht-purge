import pytest

from cht_purge.domain.documents import Leaf, StoredDocument
from cht_purge.domain.identifiers import DocumentId, Revision


def test_requires_at_least_one_leaf() -> None:
    with pytest.raises(ValueError, match="leaf"):
        StoredDocument(DocumentId("a"), ())


def test_exposes_every_leaf_revision_including_deleted() -> None:
    doc = StoredDocument(
        DocumentId("a"),
        (Leaf(Revision("2-x"), False, {}), Leaf(Revision("3-y"), True, {})),
    )
    assert doc.revisions == (Revision("2-x"), Revision("3-y"))
    assert [leaf.revision for leaf in doc.live_leaves] == [Revision("2-x")]
    assert not doc.is_deleted


def test_is_deleted_when_every_leaf_is_deleted() -> None:
    doc = StoredDocument(DocumentId("a"), (Leaf(Revision("3-y"), True, {}),))
    assert doc.is_deleted
