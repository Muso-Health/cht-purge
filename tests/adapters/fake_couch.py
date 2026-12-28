"""A mocked CouchDB 3.x reached through the CHT API proxy, built from the documented API facts.

Facts encoded here:
- basic auth on every request;
- GET /{db} is not passed through as CouchDB JSON; database info comes from POST /_dbs_info;
- purge_seq and update_seq are "<number>-<opaque>";
- POST /{db}/_purge accepts at most 100 ids;
- GET /{db}/_design/{ddoc}/_info and GET /{db}/_design/{ddoc}/_nouveau_info/{index};
- GET /{db}/_design/{ddoc} is passed through, and so is GET /{db}/_design/{ddoc}/_view/{view};
- GET /_active_tasks, /_membership, /_node/{node}/_system, /api/v2/monitoring.

Not verified on the target, taken from the CouchDB 3 documentation and source:
- GET /_node/{node}/_config/purge/{key} answers the value as a JSON string, or 404
  {"error": "not_found", "reason": "unknown_config_value"} for a key left at its default;
- POST /{db}/_bulk_get {"docs": [{"id": ...}]} without a rev answers every leaf revision of each
  document, like open_revs=all: {"results": [{"id", "docs": [{"ok": doc} or {"error": {...}}]}]},
  in request order;
- POST /{db}/_all_docs {"keys": [...]} answers one row per key, in order: {"id", "key", "value":
  {"rev"}} for a document, with "deleted": true in value for a deleted one, and
  {"key", "error": "not_found"} for one that does not exist (purged documents included);
- a view query with update=true, or GET /{db}/_design/{ddoc}/_nouveau/{index} with q, limit above 0
  and update=true, answers once the index holds every change made before the request.
"""

from __future__ import annotations

import base64
import json
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import unquote

import httpx

USER, PASSWORD = "purger", "s3cret"
BASE_URL = "https://cht.example.org"


@dataclass
class FakeLeaf:
    rev: str
    body: dict[str, Any]
    deleted: bool = False


@dataclass
class FakeCouch:
    database: str = "medic"
    documents: dict[str, list[FakeLeaf]] = field(default_factory=dict)
    update_seq: int = 100
    purge_seq: int = 0
    views: dict[str, dict[str, Any]] = field(default_factory=dict)
    nouveau: dict[tuple[str, str], dict[str, Any]] = field(default_factory=dict)
    view_functions: dict[str, dict[str, Any]] = field(default_factory=dict)
    """The ``views`` member of a design document, where a test needs its own."""
    all_nodes: list[str] = field(default_factory=lambda: ["couchdb@node1", "couchdb@node2"])
    cluster_nodes: list[str] = field(default_factory=lambda: ["couchdb@node1", "couchdb@node2"])
    down_nodes: set[str] = field(default_factory=set)
    active_tasks: list[dict[str, Any]] = field(default_factory=list)
    date: str | None = None
    """The Date header of the answer to ``/_active_tasks``; none when unset."""
    database_sizes: dict[str, int] = field(
        default_factory=lambda: {"file": 9000, "external": 5000, "active": 6000}
    )
    monitoring: dict[str, Any] = field(
        default_factory=lambda: {
            "version": {"app": "5.3.3", "node": "v20", "couchdb": "3.5.3"},
            "sentinel": {"backlog": 3},
        }
    )
    overrides: dict[tuple[str, str], httpx.Response] = field(default_factory=dict)
    purge_ignores: set[str] = field(default_factory=set)
    all_docs_refused: httpx.Response | None = None
    failures: dict[tuple[str, str], list[httpx.Response | type[httpx.TransportError]]] = field(
        default_factory=dict
    )
    requests: list[httpx.Request] = field(default_factory=list)
    purge_config: dict[str, dict[str, str]] = field(default_factory=dict)
    config_refused: httpx.Response | None = None
    bulk_get_refused: httpx.Response | None = None

    def purge_requests(self) -> list[httpx.Request]:
        return [r for r in self.requests if r.url.path.endswith("/_purge")]

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)

    def client(self) -> httpx.Client:
        return httpx.Client(
            base_url=BASE_URL,
            auth=(USER, PASSWORD),
            transport=self.transport(),
            headers={"Accept": "application/json"},
        )

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        expected = "Basic " + base64.b64encode(f"{USER}:{PASSWORD}".encode()).decode()
        if request.headers.get("authorization") != expected:
            return httpx.Response(401, json={"error": "unauthorized"})
        path = request.url.raw_path.decode().split("?")[0]
        failing = self.failures.get((request.method, path))
        if failing:
            failure = failing.pop(0)
            if isinstance(failure, httpx.Response):
                return failure
            raise failure("simulated failure", request=request)
        override = self.overrides.get((request.method, path))
        if override is not None:
            return override
        parts = [unquote(p) for p in path.strip("/").split("/")]
        return self._route(request, parts)

    def _route(self, request: httpx.Request, parts: list[str]) -> httpx.Response:
        method = request.method
        if method == "POST" and parts == ["_dbs_info"]:
            return self._dbs_info(json.loads(request.content))
        if method == "GET" and parts == ["_membership"]:
            return httpx.Response(
                200, json={"all_nodes": self.all_nodes, "cluster_nodes": self.cluster_nodes}
            )
        if method == "GET" and len(parts) == 3 and parts[0] == "_node" and parts[2] == "_system":
            return self._system(parts[1])
        if (
            method == "GET"
            and len(parts) == 5
            and parts[0] == "_node"
            and parts[2:4]
            == [
                "_config",
                "purge",
            ]
        ):
            return self._purge_config(parts[1], parts[4])
        if method == "GET" and parts == ["_active_tasks"]:
            headers = {"date": self.date} if self.date is not None else None
            return httpx.Response(200, json=self.active_tasks, headers=headers)
        if method == "GET" and parts == ["api", "v2", "monitoring"]:
            return httpx.Response(200, json=self.monitoring)
        if method == "GET" and parts == ["api", "info"]:
            return httpx.Response(200, json={"version": "5.3.3"})
        if parts[0] != self.database:
            return httpx.Response(
                404, json={"error": "not_found", "reason": "Database does not exist."}
            )
        return self._route_database(request, parts)

    def _route_database(self, request: httpx.Request, parts: list[str]) -> httpx.Response:
        method = request.method
        if method == "GET" and len(parts) == 1:
            return httpx.Response(
                200, text="<html>CHT</html>", headers={"content-type": "text/html"}
            )
        if method == "POST" and parts[1:] == ["_all_docs"]:
            return self.all_docs_refused or self._all_docs(json.loads(request.content))
        if method == "POST" and parts[1:] == ["_bulk_get"]:
            return self.bulk_get_refused or self._bulk_get(json.loads(request.content))
        if method == "POST" and parts[1:] == ["_purge"]:
            return self._purge(json.loads(request.content))
        if method == "GET" and len(parts) == 4 and parts[1] == "_design" and parts[3] == "_info":
            return self._view_info(parts[2])
        if (
            method == "GET"
            and len(parts) == 5
            and parts[1] == "_design"
            and parts[3] == "_nouveau_info"
        ):
            return self._nouveau_info(parts[2], parts[4])
        if method == "GET" and len(parts) == 3 and parts[1] == "_design":
            return self._design_document(parts[2])
        if method == "GET" and len(parts) == 5 and parts[1] == "_design" and parts[3] == "_view":
            return self._query_view(request, parts[2], parts[4])
        if method == "GET" and len(parts) == 5 and parts[1] == "_design" and parts[3] == "_nouveau":
            return self._search_nouveau(request, parts[2], parts[4])
        if method == "GET" and len(parts) == 2:
            return self._open_revs(request, parts[1])
        return httpx.Response(404, json={"error": "not_found"})

    def _dbs_info(self, body: dict[str, Any]) -> httpx.Response:
        rows = []
        for key in body["keys"]:
            if key != self.database:
                rows.append({"key": key, "error": "not_found"})
                continue
            live = sum(
                1 for leaves in self.documents.values() if any(not leaf.deleted for leaf in leaves)
            )
            rows.append(
                {
                    "key": key,
                    "info": {
                        "db_name": key,
                        "doc_count": live,
                        "doc_del_count": len(self.documents) - live,
                        "update_seq": f"{self.update_seq}-g1AAAAJbeJzLYWBg",
                        "purge_seq": f"{self.purge_seq}-g1AAAAJbeJzLYWBg",
                        "sizes": dict(self.database_sizes),
                        "cluster": {"q": 8, "n": 1, "w": 1, "r": 1},
                    },
                }
            )
        return httpx.Response(200, json=rows)

    def _all_docs(self, body: dict[str, Any]) -> httpx.Response:
        rows: list[dict[str, Any]] = []
        for key in body["keys"]:
            leaves = self.documents.get(key)
            if leaves is None:
                rows.append({"key": key, "error": "not_found"})
                continue
            live = [leaf for leaf in leaves if not leaf.deleted]
            value: dict[str, Any] = {"rev": max((live or leaves), key=_rev_order).rev}
            if not live:
                value["deleted"] = True
            rows.append({"id": key, "key": key, "value": value})
        return httpx.Response(200, json={"total_rows": len(self.documents), "rows": rows})

    def _open_revs(self, request: httpx.Request, doc_id: str) -> httpx.Response:
        if request.url.params.get("open_revs") != "all":
            return httpx.Response(400, json={"error": "bad_request"})
        if request.headers.get("accept") != "application/json":
            return httpx.Response(
                200, text="--multipart", headers={"content-type": "multipart/mixed"}
            )
        leaves = self.documents.get(doc_id)
        if leaves is None:
            return httpx.Response(404, json={"error": "not_found", "reason": "missing"})
        rows = []
        for leaf in leaves:
            doc = {"_id": doc_id, "_rev": leaf.rev, **leaf.body}
            if leaf.deleted:
                doc = {"_id": doc_id, "_rev": leaf.rev, "_deleted": True}
            rows.append({"ok": doc})
        return httpx.Response(200, json=rows)

    def _purge_config(self, node: str, key: str) -> httpx.Response:
        if self.config_refused is not None:
            return self.config_refused
        value = self.purge_config.get(node, {}).get(key)
        if value is None:
            return httpx.Response(
                404, json={"error": "not_found", "reason": "unknown_config_value"}
            )
        return httpx.Response(200, json=value)

    def max_document_ids(self) -> int:
        values = [int(c["max_document_id_number"]) for c in self.purge_config.values() if c]
        return min(values) if values else 100

    def _bulk_get(self, body: dict[str, Any]) -> httpx.Response:
        results = []
        for item in body["docs"]:
            doc_id = item["id"]
            leaves = self.documents.get(doc_id)
            if leaves is None:
                error = {
                    "id": doc_id,
                    "rev": "undefined",
                    "error": "not_found",
                    "reason": "missing",
                }
                results.append({"id": doc_id, "docs": [{"error": error}]})
                continue
            docs = []
            for leaf in leaves:
                doc = {"_id": doc_id, "_rev": leaf.rev, **leaf.body}
                if leaf.deleted:
                    doc = {"_id": doc_id, "_rev": leaf.rev, "_deleted": True}
                docs.append({"ok": doc})
            results.append({"id": doc_id, "docs": docs})
        return httpx.Response(200, json={"results": results})

    def _purge(self, body: dict[str, list[str]]) -> httpx.Response:
        if len(body) > self.max_document_ids():
            return httpx.Response(
                400,
                json={"error": "bad_request", "reason": "Exceeded maximum number of documents."},
            )
        purged: dict[str, list[str]] = {}
        for doc_id, revs in body.items():
            leaves = self.documents.get(doc_id, [])
            if doc_id in self.purge_ignores:
                purged[doc_id] = []
                continue
            removed = [r for r in revs if any(leaf.rev == r for leaf in leaves)]
            remaining = [leaf for leaf in leaves if leaf.rev not in removed]
            if remaining:
                self.documents[doc_id] = remaining
            else:
                self.documents.pop(doc_id, None)
            purged[doc_id] = removed
        self.purge_seq += 1
        return httpx.Response(201, json={"purge_seq": None, "purged": purged})

    def _view_info(self, ddoc: str) -> httpx.Response:
        if ddoc not in self.views:
            return httpx.Response(404, json={"error": "not_found", "reason": "missing"})
        state = {"pending": 0, "purge_seq": self.purge_seq, **self.views[ddoc]}
        return httpx.Response(
            200,
            json={
                "name": ddoc,
                "view_index": {
                    "updates_pending": {
                        "minimum": state["pending"],
                        "preferred": state["pending"],
                        "total": state["pending"],
                    },
                    "waiting_commit": False,
                    "waiting_clients": 0,
                    "updater_running": state.get("running", False),
                    "update_seq": self.update_seq - state["pending"],
                    "purge_seq": state["purge_seq"],
                    "sizes": {"file": 4096, "external": 10, "active": 2048},
                    "signature": "abc",
                    "language": "javascript",
                    "compact_running": state.get("compacting", False),
                },
            },
        )

    def _nouveau_info(self, ddoc: str, index: str) -> httpx.Response:
        known = self.nouveau.get((ddoc, index))
        if known is None:
            return httpx.Response(404, json={"error": "not_found"})
        state = {"update_seq": self.update_seq, "purge_seq": self.purge_seq, **known}
        return httpx.Response(
            200,
            json={
                "name": f"_design/{ddoc}/{index}",
                "search_index": {
                    "update_seq": state["update_seq"],
                    "purge_seq": state["purge_seq"],
                    "num_docs": 42,
                    "disk_size": 8192,
                },
            },
        )

    def _design_document(self, ddoc: str) -> httpx.Response:
        if ddoc not in self.views:
            return httpx.Response(404, json={"error": "not_found", "reason": "missing"})
        views = self.view_functions.get(ddoc, {"by_type": {"map": "function (doc) {}"}})
        return httpx.Response(200, json={"_id": f"_design/{ddoc}", "_rev": "1-a", "views": views})

    def _query_view(self, request: httpx.Request, ddoc: str, view: str) -> httpx.Response:
        if ddoc not in self.views:
            return httpx.Response(404, json={"error": "not_found", "reason": "missing"})
        if request.url.params.get("update", "true") == "true":
            self.views[ddoc] = {}
        return httpx.Response(200, json={"total_rows": 7, "offset": 0, "rows": []})

    def _search_nouveau(self, request: httpx.Request, ddoc: str, index: str) -> httpx.Response:
        params = request.url.params
        if (ddoc, index) not in self.nouveau:
            return httpx.Response(404, json={"error": "not_found"})
        if "q" not in params or int(params.get("limit", "25")) < 1:
            return httpx.Response(400, json={"error": "query_parse_error"})
        if params.get("update", "true") == "true":
            self.nouveau[ddoc, index] = {}
        return httpx.Response(200, json={"total_hits": 42, "hits": [], "bookmark": "x"})

    def _system(self, node: str) -> httpx.Response:
        if node in self.down_nodes or node not in self.all_nodes:
            return httpx.Response(500, json={"error": "nodedown"})
        return httpx.Response(
            200,
            json={
                "uptime": 1000,
                "memory": {"processes": 123456, "binary": 1},
                "run_queue": 2,
                "process_count": 900,
                "process_limit": 262144,
                "message_queues": {},
            },
        )


def _rev_order(leaf: FakeLeaf) -> tuple[int, str]:
    generation, _, digest = leaf.rev.partition("-")
    return int(generation), digest
