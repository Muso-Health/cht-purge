from __future__ import annotations

from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote

from cht_purge.adapters.http import JsonHttp
from cht_purge.adapters.json_values import as_int, as_list, as_object, as_str, field
from cht_purge.application.ports import PurgeResponse, UnexpectedResponseError
from cht_purge.domain.batch import MAX_BATCH_SIZE, PurgeRequest
from cht_purge.domain.documents import Leaf, StoredDocument
from cht_purge.domain.identifiers import DocumentId, Revision, SequenceNumber
from cht_purge.domain.indexes import DatabaseInfo


def segment(value: str) -> str:
    return quote(value, safe="")


class CouchDB3DocumentStore:
    """One database, reached through a proxy that does not pass ``GET /{db}`` through."""

    def __init__(self, http: JsonHttp, database: str) -> None:
        self._http = http
        self._database = database
        self._root = f"/{segment(database)}"

    def database_info(self) -> DatabaseInfo:
        response = self._http.post("/_dbs_info", {"keys": [self._database]}, expected=(200,))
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
