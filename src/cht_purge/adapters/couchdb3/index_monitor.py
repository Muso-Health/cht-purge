from __future__ import annotations

from collections.abc import Sequence

from cht_purge.adapters.http import JsonHttp
from cht_purge.adapters.json_values import as_int, as_object, field, optional_int
from cht_purge.adapters.parallel import probe_pool
from cht_purge.application.ports import UnexpectedResponseError
from cht_purge.domain.identifiers import SequenceNumber
from cht_purge.domain.indexes import IndexKind, IndexState, WatchedIndex

from .document_store import segment


def _sequence(value: object, what: str) -> int:
    try:
        return SequenceNumber.parse(value).number
    except ValueError as error:
        raise UnexpectedResponseError(f"{what}: {error}") from error


class CouchDB3IndexMonitor:
    """Reads index state without querying views, so it never triggers an index update."""

    def __init__(self, http: JsonHttp, database: str) -> None:
        self._http = http
        self._root = f"/{segment(database)}"

    def observe(self, indexes: Sequence[WatchedIndex]) -> tuple[IndexState, ...]:
        """Every index at once: one round trip, not one per index."""
        with probe_pool(len(indexes)) as pool:
            return tuple(pool.map(self._observe, indexes))

    def _observe(self, index: WatchedIndex) -> IndexState:
        design = f"{self._root}/_design/{segment(index.design_doc)}"
        if index.kind is IndexKind.VIEW:
            return self._view(index, design)
        return self._nouveau(index, design)

    def _view(self, index: WatchedIndex, design: str) -> IndexState:
        what = f"{index.label} _info"
        body = as_object(self._http.get(f"{design}/_info").body, what)
        view_index = as_object(field(body, "view_index", what), what)
        pending = as_object(field(view_index, "updates_pending", what), what)
        sizes = view_index.get("sizes")
        running = view_index.get("updater_running")
        compacting = view_index.get("compact_running")
        return IndexState(
            index=index,
            updates_pending=as_int(field(pending, "total", what), f"{what} updates_pending.total"),
            update_seq=None,
            purge_seq=_sequence(field(view_index, "purge_seq", what), what),
            size_bytes=optional_int(sizes, "file") if isinstance(sizes, dict) else None,
            updater_running=running if isinstance(running, bool) else None,
            active_bytes=optional_int(sizes, "active") if isinstance(sizes, dict) else None,
            compacting=compacting if isinstance(compacting, bool) else None,
        )

    def _nouveau(self, index: WatchedIndex, design: str) -> IndexState:
        what = f"{index.label} _nouveau_info"
        name = segment(index.name or "")
        body = as_object(self._http.get(f"{design}/_nouveau_info/{name}").body, what)
        search_index = as_object(field(body, "search_index", what), what)
        return IndexState(
            index=index,
            updates_pending=None,
            update_seq=_sequence(field(search_index, "update_seq", what), what),
            purge_seq=_sequence(field(search_index, "purge_seq", what), what),
            size_bytes=optional_int(search_index, "disk_size"),
        )
