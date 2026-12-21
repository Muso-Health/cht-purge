from __future__ import annotations

from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from enum import StrEnum
from urllib.parse import quote

from cht_purge.adapters.http import JsonHttp
from cht_purge.adapters.json_values import as_int, as_list, as_object, as_str, field, optional_int
from cht_purge.adapters.parallel import probe_pool
from cht_purge.application.ports import (
    PresenceCheck,
    PurgeResponse,
    UnavailableError,
    UnexpectedResponseError,
)
from cht_purge.domain.batch import (
    COUCHDB_PURGE_DEFAULTS,
    MAX_BATCH_SIZE,
    PurgeLimits,
    PurgeRequest,
)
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


class FetchMethod(StrEnum):
    """How revisions are fetched: ``auto`` asks in bulk and, if the very first bulk request
    fails, asks one document per request from then on."""

    AUTO = "auto"
    BULK = "bulk"
    PER_DOCUMENT = "per_document"


BULK_FETCH_SIZE = 100
_LIMIT_KEYS = ("max_document_id_number", "max_revisions_number")


class CouchDB3DocumentStore:
    """One database, reached through a proxy that does not pass ``GET /{db}`` through."""

    def __init__(
        self,
        http: JsonHttp,
        database: str,
        presence_check: PresenceCheckMode = PresenceCheckMode.AUTO,
        fetch: FetchMethod = FetchMethod.AUTO,
    ) -> None:
        self._http = http
        self._database = database
        self._root = f"/{segment(database)}"
        self._presence_mode = presence_check
        self._bulk_worked = False
        self._fetch = fetch
        self._bulk_fetch_worked = False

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
        sizes = info.get("sizes")
        sizes = sizes if isinstance(sizes, dict) else {}
        try:
            return DatabaseInfo(
                doc_count=as_int(field(info, "doc_count", "_dbs_info"), "doc_count"),
                doc_del_count=as_int(field(info, "doc_del_count", "_dbs_info"), "doc_del_count"),
                update_seq=SequenceNumber.parse(field(info, "update_seq", "_dbs_info")),
                purge_seq=SequenceNumber.parse(field(info, "purge_seq", "_dbs_info")),
                file_bytes=optional_int(sizes, "file"),
                active_bytes=optional_int(sizes, "active"),
            )
        except ValueError as error:
            raise UnexpectedResponseError(f"_dbs_info: {error}") from error

    @property
    def fetch_method(self) -> str:
        return PER_DOCUMENT if self._fetch is FetchMethod.PER_DOCUMENT else BULK

    def fetch(
        self, ids: Sequence[DocumentId], concurrency: int = 1
    ) -> Mapping[DocumentId, StoredDocument | None]:
        if self._fetch is not FetchMethod.PER_DOCUMENT and ids:
            try:
                found = self._bulk_get(ids, concurrency)
            except UnavailableError:
                raise
            except UnexpectedResponseError:
                if self._fetch is FetchMethod.BULK or self._bulk_fetch_worked:
                    raise
                self._fetch = FetchMethod.PER_DOCUMENT
            else:
                self._bulk_fetch_worked = True
                return found
        return self._per_document(ids, concurrency)

    def _bulk_get(
        self, ids: Sequence[DocumentId], concurrency: int
    ) -> dict[DocumentId, StoredDocument | None]:
        chunks = [ids[i : i + BULK_FETCH_SIZE] for i in range(0, len(ids), BULK_FETCH_SIZE)]
        if concurrency <= 1 or len(chunks) == 1:
            parts = [self._bulk_get_chunk(chunk) for chunk in chunks]
        else:
            with ThreadPoolExecutor(max_workers=min(concurrency, len(chunks))) as pool:
                parts = list(pool.map(self._bulk_get_chunk, chunks))
        return {doc_id: doc for part in parts for doc_id, doc in part.items()}

    def _bulk_get_chunk(self, ids: Sequence[DocumentId]) -> dict[DocumentId, StoredDocument | None]:
        """Without a revision, CouchDB answers every leaf of each document, as open_revs=all."""
        response = self._http.post(
            f"{self._root}/_bulk_get",
            {"docs": [{"id": doc_id} for doc_id in ids]},
            expected=(200,),
            read_only=True,
        )
        payload = as_object(response.body, "_bulk_get")
        results = as_list(field(payload, "results", "_bulk_get"), "_bulk_get results")
        if len(results) != len(ids):
            raise UnexpectedResponseError(
                f"_bulk_get: {len(results)} result(s) for {len(ids)} document(s)"
            )
        found: dict[DocumentId, StoredDocument | None] = {}
        for document_id, item in zip(ids, results, strict=True):
            result = as_object(item, "_bulk_get result")
            if result.get("id") != document_id:
                raise UnexpectedResponseError(
                    f"_bulk_get: result for {result.get('id')!r} where {document_id!r} was expected"
                )
            found[document_id] = _leaves_of(
                document_id, as_list(field(result, "docs", "_bulk_get result"), "_bulk_get docs")
            )
        return found

    def _per_document(
        self, ids: Sequence[DocumentId], concurrency: int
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
            except UnavailableError:
                raise
            except UnexpectedResponseError:
                if self._presence_mode is PresenceCheckMode.BULK or self._bulk_worked:
                    raise
                self._presence_mode = PresenceCheckMode.PER_DOCUMENT
            else:
                self._bulk_worked = True
                return PresenceCheck(found, BULK)
        fetched = self._per_document(ids, concurrency)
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

    def purge_limits(self) -> PurgeLimits:
        """The lowest limits of every cluster node; a limit is unknown if any node's cannot be
        read. A key that is not set has CouchDB's default."""
        try:
            membership = as_object(self._http.get("/_membership").body, "_membership")
            nodes = as_list(field(membership, "cluster_nodes", "_membership"), "_membership")
        except UnexpectedResponseError:
            return PurgeLimits()
        names = [as_str(node, "_membership node") for node in nodes]
        asked = [(name, key) for name in names for key in _LIMIT_KEYS]
        with probe_pool(len(asked)) as pool:
            values = list(pool.map(lambda pair: self._purge_setting(*pair), asked))
        limits: list[int | None] = []
        for position, key in enumerate(_LIMIT_KEYS):
            found = values[position :: len(_LIMIT_KEYS)]
            known = [v for v in found if v is not None]
            limits.append(min(known) if known and len(known) == len(found) else None)
            del key
        try:
            return PurgeLimits(limits[0], limits[1])
        except ValueError:
            return PurgeLimits()

    def _purge_setting(self, node: str, key: str) -> int | None:
        path = f"/_node/{segment(node)}/_config/purge/{key}"
        try:
            response = self._http.get(path, expected=(200, 404))
        except UnexpectedResponseError:
            return None
        if response.status == 404:
            body = response.body
            unset = isinstance(body, dict) and body.get("reason") == "unknown_config_value"
            return _DEFAULT_LIMITS[key] if unset else None
        value = response.body
        return int(value) if isinstance(value, str) and value.strip().isdigit() else None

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


_DEFAULT_LIMITS = {
    "max_document_id_number": COUCHDB_PURGE_DEFAULTS.max_document_ids,
    "max_revisions_number": COUCHDB_PURGE_DEFAULTS.max_revisions,
}


def _leaves_of(document_id: DocumentId, entries: list[object]) -> StoredDocument | None:
    leaves: list[Leaf] = []
    for item in entries:
        entry = as_object(item, "_bulk_get entry")
        if "ok" in entry:
            doc = as_object(entry["ok"], "_bulk_get doc")
            revision = Revision(as_str(field(doc, "_rev", "_bulk_get doc"), "_rev"))
            leaves.append(Leaf(revision, doc.get("_deleted") is True, doc))
            continue
        error = as_object(field(entry, "error", "_bulk_get entry"), "_bulk_get error")
        if error.get("error") != "not_found":
            raise UnexpectedResponseError(
                f"_bulk_get: {document_id!r} returned error {error.get('error')!r}"
            )
    return StoredDocument(document_id, tuple(leaves)) if leaves else None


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
