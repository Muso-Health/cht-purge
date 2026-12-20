from __future__ import annotations

from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from enum import StrEnum
from urllib.parse import quote

from cht_purge.adapters.http import JsonHttp
from cht_purge.adapters.json_values import as_int, as_list, as_object, as_str, field
from cht_purge.application.ports import PresenceCheck, PurgeResponse, UnexpectedResponseError
from cht_purge.domain.batch import MAX_BATCH_SIZE, PurgeRequest
from cht_purge.domain.documents import Leaf, StoredDocument
from cht_purge.domain.identifiers import DocumentId, Revision, SequenceNumber
from cht_purge.domain.indexes import DatabaseInfo
from cht_purge.domain.verification import MAX_CHECK_SIZE, Presence


def segment(value: str) -> str:
    return quote(value, safe="")


class PresenceCheckMode(StrEnum):
    """``auto`` asks in bulk and, if the very first bulk request fails, checks one document per
    request from then on."""

    AUTO = "auto"
    BULK = "bulk"
    PER_DOCUMENT = "per_document"


BULK = "bulk"
PER_DOCUMENT = "per_document"


class CouchDB3DocumentStore:
    """One database, reached through a proxy that does not pass ``GET /{db}`` through."""

    def __init__(
        self,
        http: JsonHttp,
        database: str,
        presence_check: PresenceCheckMode = PresenceCheckMode.AUTO,
    ) -> None:
        self._http = http
        self._database = database
        self._root = f"/{segment(database)}"
        self._presence_mode = presence_check
        self._bulk_worked = False

    def database_info(self) -> DatabaseInfo:
        response = self._http.post(
            "/_dbs_info", {"keys": [self._database]}, expected=(200,), read_only=True
        )
        rows = as_list(response.body, "_dbs_info")
        if len(rows) != 1:
            raise UnexpectedResponseError(f"_dbs_info: expected 1 row, got {len(rows)}")
        row = as_object(rows[0], "_dbs_info row")
        if "info" not in row:
            raise UnexpectedResponseError(
                f"_dbs_info: {self._database!r} returned {row.get('error', 'no info')}"
            )
        info = as_object(row["info"], "_dbs_info info")
        try:
            return DatabaseInfo(
                doc_count=as_int(field(info, "doc_count", "_dbs_info"), "doc_count"),
                doc_del_count=as_int(field(info, "doc_del_count", "_dbs_info"), "doc_del_count"),
                update_seq=SequenceNumber.parse(field(info, "update_seq", "_dbs_info")),
                purge_seq=SequenceNumber.parse(field(info, "purge_seq", "_dbs_info")),
            )
        except ValueError as error:
            raise UnexpectedResponseError(f"_dbs_info: {error}") from error

    def fetch(
        self, ids: Sequence[DocumentId], concurrency: int = 1
    ) -> Mapping[DocumentId, StoredDocument | None]:
        if concurrency <= 1 or len(ids) <= 1:
            return {document_id: self._open_revs(document_id) for document_id in ids}
        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            documents = list(pool.map(self._open_revs, ids))
        return dict(zip(ids, documents, strict=True))

    def _open_revs(self, document_id: DocumentId) -> StoredDocument | None:
        path = f"{self._root}/{segment(document_id)}"
        response = self._http.get(path, params={"open_revs": "all"}, expected=(200, 404))
        if response.status == 404:
            return None
        leaves: list[Leaf] = []
        for row in as_list(response.body, "open_revs"):
            entry = as_object(row, "open_revs row")
            if "ok" not in entry:
                continue
            doc = as_object(entry["ok"], "open_revs doc")
            revision = Revision(as_str(field(doc, "_rev", "open_revs doc"), "_rev"))
            deleted = doc.get("_deleted") is True
            leaves.append(Leaf(revision, deleted, doc))
        if not leaves:
            return None
        return StoredDocument(document_id, tuple(leaves))

    def presence(self, ids: Sequence[DocumentId], concurrency: int = 1) -> PresenceCheck:
        if len(ids) > MAX_CHECK_SIZE:
            raise ValueError(f"a presence check holds at most {MAX_CHECK_SIZE} documents")
        if not ids:
            return PresenceCheck({}, self._current_method())
        if self._presence_mode is not PresenceCheckMode.PER_DOCUMENT:
            try:
                found = self._all_docs(ids)
            except UnexpectedResponseError:
                if self._presence_mode is PresenceCheckMode.BULK or self._bulk_worked:
                    raise
                self._presence_mode = PresenceCheckMode.PER_DOCUMENT
            else:
                self._bulk_worked = True
                return PresenceCheck(found, BULK)
        fetched = self.fetch(ids, concurrency)
        return PresenceCheck(
            {doc_id: _presence_of(document) for doc_id, document in fetched.items()},
            PER_DOCUMENT,
        )

    def _current_method(self) -> str:
        return PER_DOCUMENT if self._presence_mode is PresenceCheckMode.PER_DOCUMENT else BULK

    def _all_docs(self, ids: Sequence[DocumentId]) -> dict[DocumentId, Presence | None]:
        response = self._http.post(
            f"{self._root}/_all_docs", {"keys": list(ids)}, expected=(200,), read_only=True
        )
        payload = as_object(response.body, "_all_docs")
        rows = as_list(field(payload, "rows", "_all_docs"), "_all_docs rows")
        if len(rows) != len(ids):
            raise UnexpectedResponseError(f"_all_docs: {len(rows)} row(s) for {len(ids)} key(s)")
        found: dict[DocumentId, Presence | None] = {}
        for document_id, item in zip(ids, rows, strict=True):
            row = as_object(item, "_all_docs row")
            if row.get("key") != document_id:
                raise UnexpectedResponseError(
                    f"_all_docs: row for {row.get('key')!r} where {document_id!r} was expected"
                )
            if "error" in row:
                if row["error"] != "not_found":
                    raise UnexpectedResponseError(
                        f"_all_docs: {document_id!r} returned error {row['error']!r}"
                    )
                found[document_id] = None
                continue
            value = as_object(field(row, "value", "_all_docs row"), "_all_docs value")
            revision = Revision(as_str(field(value, "rev", "_all_docs value"), "rev"))
            found[document_id] = Presence(revision, deleted=value.get("deleted") is True)
        return found

    def purge(self, request: PurgeRequest) -> PurgeResponse:
        if len(request) > MAX_BATCH_SIZE:
            raise ValueError(f"a purge request holds at most {MAX_BATCH_SIZE} documents")
        body = {document_id: list(revisions) for document_id, revisions in request.items()}
        response = self._http.post(f"{self._root}/_purge", body, expected=(201, 202))
        payload = as_object(response.body, "_purge")
        purged_map = as_object(field(payload, "purged", "_purge"), "_purge purged")
        purged = {
            DocumentId(doc_id): tuple(
                Revision(as_str(rev, "_purge revision")) for rev in as_list(revs, "_purge revs")
            )
            for doc_id, revs in purged_map.items()
        }
        return PurgeResponse(purged, response.status, response.latency_ms)


def _presence_of(document: StoredDocument | None) -> Presence | None:
    """CouchDB's winner: a live leaf before a deleted one, then the highest generation, then the
    highest revision hash."""
    if document is None:
        return None
    leaves = document.live_leaves or document.leaves
    winner = max(leaves, key=lambda leaf: _revision_order(leaf.revision))
    return Presence(winner.revision, document.is_deleted)


def _revision_order(revision: Revision) -> tuple[int, str]:
    generation, _, digest = revision.partition("-")
    return (int(generation), digest) if generation.isdigit() else (0, revision)
