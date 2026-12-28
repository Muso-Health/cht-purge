from __future__ import annotations

import time
from collections.abc import Mapping, Sequence

from cht_purge.adapters.http import HttpStatusError, JsonHttp, RequestTimeoutError
from cht_purge.adapters.json_values import as_object
from cht_purge.adapters.parallel import probe_pool
from cht_purge.application.ports import UnexpectedResponseError
from cht_purge.domain.indexes import ForcedUpdate, ForcedUpdateResult, IndexKind, WatchedIndex

from .document_store import segment

REFUSALS = frozenset({401, 403, 404})

_VIEW_QUERY = {"limit": "0", "reduce": "false", "update": "true"}
_NOUVEAU_QUERY = {"q": "*:*", "limit": "1", "update": "true"}


class _NoViewError(UnexpectedResponseError):
    """The design document has no view to query."""


class CouchDB3IndexUpdater:
    """Updates an index by querying it: CouchDB answers a query with ``update=true`` once the
    index holds every change made before it. Nothing is read from the answer, and no request
    is retried."""

    def __init__(self, http: JsonHttp, database: str) -> None:
        self._http = http
        self._root = f"/{segment(database)}"
        self._views: dict[str, str] = {}
        """One view of each design document already looked up; any of them updates them all."""

    def update(
        self, indexes: Sequence[WatchedIndex], timeout_seconds: float
    ) -> tuple[ForcedUpdate, ...]:
        with probe_pool(len(indexes)) as pool:
            return tuple(pool.map(lambda index: self._update(index, timeout_seconds), indexes))

    def _update(self, index: WatchedIndex, timeout_seconds: float) -> ForcedUpdate:
        started = time.monotonic()
        deadline = started + timeout_seconds
        result, detail, refused = ForcedUpdateResult.UPDATED, "", False
        try:
            self._query(index, deadline)
        except RequestTimeoutError as error:
            result, detail = ForcedUpdateResult.TIMED_OUT, str(error)
        except UnexpectedResponseError as error:
            result, detail = ForcedUpdateResult.FAILED, str(error)
            refused = isinstance(error, _NoViewError) or (
                isinstance(error, HttpStatusError) and error.status in REFUSALS
            )
        return ForcedUpdate(index, result, time.monotonic() - started, detail, refused)

    def _query(self, index: WatchedIndex, deadline: float) -> None:
        design = f"{self._root}/_design/{segment(index.design_doc)}"
        if index.kind is IndexKind.VIEW:
            view = self._view_of(index.design_doc, design, deadline)
            self._get(f"{design}/_view/{segment(view)}", deadline, _VIEW_QUERY)
        else:
            self._get(f"{design}/_nouveau/{segment(index.name or '')}", deadline, _NOUVEAU_QUERY)

    def _view_of(self, design_doc: str, design: str, deadline: float) -> str:
        known = self._views.get(design_doc)
        if known is not None:
            return known
        views = as_object(self._get(design, deadline), design).get("views")
        names = [name for name in views if name != "lib"] if isinstance(views, dict) else []
        if not names:
            raise _NoViewError(f"GET {design}: the design document has no view")
        self._views[design_doc] = str(names[0])
        return self._views[design_doc]

    def _get(self, path: str, deadline: float, params: Mapping[str, str] | None = None) -> object:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RequestTimeoutError(f"GET {path}: no time left to send it")
        return self._http.get(path, params=params, timeout_seconds=remaining, retry=False).body
