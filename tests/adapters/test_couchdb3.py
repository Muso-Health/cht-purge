import json
import threading
import time

import httpx
import pytest

from cht_purge.adapters.couchdb3 import (
    CouchDB3ClusterHealth,
    CouchDB3DocumentStore,
    CouchDB3IndexMonitor,
    PresenceCheckMode,
)
from cht_purge.adapters.http import POOL_LIMITS, JsonHttp, make_client
from cht_purge.adapters.retries import RetryRecorder
from cht_purge.application.ports import UnexpectedResponseError
from cht_purge.domain.identifiers import DocumentId, Revision
from cht_purge.domain.indexes import WatchedIndex
from cht_purge.domain.pace import MAX_FETCH_CONCURRENCY
from cht_purge.domain.retry import RetryPolicy
from cht_purge.domain.verification import MAX_CHECK_SIZE, Presence

from .concurrency import Overlap
from .fake_couch import FakeCouch, FakeLeaf


def http(couch: FakeCouch) -> JsonHttp:
    return JsonHttp(couch.client())


@pytest.fixture
def couch() -> FakeCouch:
    return FakeCouch(
        documents={
            "a": [FakeLeaf("2-a", {"type": "data_record"}), FakeLeaf("3-ad", {}, deleted=True)],
            "b": [FakeLeaf("1-b", {"type": "data_record"}), FakeLeaf("1-bc", {"type": "x"})],
            "gone": [FakeLeaf("2-g", {}, deleted=True)],
        },
        views={"medic": {"pending": 4, "purge_seq": 7, "running": True}},
        nouveau={("medic", "contacts"): {"update_seq": 90, "purge_seq": 7}},
    )


class TestDocumentStore:
    def test_database_info_comes_from_dbs_info(self, couch: FakeCouch) -> None:
        info = CouchDB3DocumentStore(http(couch), "medic").database_info()
        assert (info.doc_count, info.doc_del_count) == (2, 1)
        assert info.update_seq.number == 100
        assert info.purge_seq.number == 0
        request = couch.requests[-1]
        assert (request.method, request.url.path) == ("POST", "/_dbs_info")

    def test_missing_database_is_unexpected(self, couch: FakeCouch) -> None:
        with pytest.raises(UnexpectedResponseError, match="not_found"):
            CouchDB3DocumentStore(http(couch), "nope").database_info()

    def test_fetch_returns_every_leaf_including_conflicts_and_deleted(
        self, couch: FakeCouch
    ) -> None:
        fetched = CouchDB3DocumentStore(http(couch), "medic").fetch(
            [DocumentId("a"), DocumentId("b"), DocumentId("missing")]
        )
        a, b = fetched[DocumentId("a")], fetched[DocumentId("b")]
        assert a is not None
        assert b is not None
        assert a.revisions == ("2-a", "3-ad")
        assert [leaf.deleted for leaf in a.leaves] == [False, True]
        assert a.leaves[0].body["type"] == "data_record"
        assert b.revisions == ("1-b", "1-bc")
        assert fetched[DocumentId("missing")] is None

    def test_fetch_in_parallel_returns_the_same_documents(self, couch: FakeCouch) -> None:
        store = CouchDB3DocumentStore(http(couch), "medic")
        ids = [DocumentId("a"), DocumentId("b"), DocumentId("missing"), DocumentId("gone")]
        assert store.fetch(ids, concurrency=4) == store.fetch(ids)

    def test_fetch_asks_for_json_open_revs(self, couch: FakeCouch) -> None:
        CouchDB3DocumentStore(http(couch), "medic").fetch([DocumentId("a")])
        request = couch.requests[-1]
        assert request.url.params["open_revs"] == "all"
        assert request.headers["accept"] == "application/json"

    def test_fetch_escapes_document_ids(self, couch: FakeCouch) -> None:
        couch.documents["a/b c"] = [FakeLeaf("1-x", {"type": "data_record"})]
        fetched = CouchDB3DocumentStore(http(couch), "medic").fetch([DocumentId("a/b c")])
        assert fetched[DocumentId("a/b c")] is not None
        assert couch.requests[-1].url.raw_path.startswith(b"/medic/a%2Fb%20c")

    def test_deleted_only_document_is_returned_as_deleted(self, couch: FakeCouch) -> None:
        gone = CouchDB3DocumentStore(http(couch), "medic").fetch([DocumentId("gone")])[
            DocumentId("gone")
        ]
        assert gone is not None
        assert gone.is_deleted

    def test_missing_leaf_rows_are_ignored(self, couch: FakeCouch) -> None:
        couch.overrides[("GET", "/medic/a")] = httpx.Response(
            200, json=[{"missing": "9-zz"}, {"ok": {"_id": "a", "_rev": "2-a", "type": "t"}}]
        )
        doc = CouchDB3DocumentStore(http(couch), "medic").fetch([DocumentId("a")])[DocumentId("a")]
        assert doc is not None
        assert doc.revisions == ("2-a",)

    def test_empty_open_revs_means_missing(self, couch: FakeCouch) -> None:
        couch.overrides[("GET", "/medic/a")] = httpx.Response(200, json=[])
        fetched = CouchDB3DocumentStore(http(couch), "medic").fetch([DocumentId("a")])
        assert fetched[DocumentId("a")] is None

    def test_purge_sends_all_revisions_and_returns_confirmation(self, couch: FakeCouch) -> None:
        store = CouchDB3DocumentStore(http(couch), "medic")
        response = store.purge({DocumentId("a"): (Revision("2-a"), Revision("3-ad"))})
        assert response.http_status == 201
        assert response.purged == {DocumentId("a"): (Revision("2-a"), Revision("3-ad"))}
        assert "a" not in couch.documents
        assert couch.purge_seq == 1
        assert response.latency_ms >= 0

    def test_purge_refuses_more_than_one_hundred_ids(self, couch: FakeCouch) -> None:
        store = CouchDB3DocumentStore(http(couch), "medic")
        request = {DocumentId(f"d{i}"): (Revision("1-x"),) for i in range(101)}
        with pytest.raises(ValueError, match="100"):
            store.purge(request)
        assert couch.requests == []

    def test_purge_error_status_is_unexpected(self, couch: FakeCouch) -> None:
        couch.overrides[("POST", "/medic/_purge")] = httpx.Response(500, json={"error": "x"})
        with pytest.raises(UnexpectedResponseError, match="500"):
            CouchDB3DocumentStore(http(couch), "medic").purge({DocumentId("a"): (Revision("2-a"),)})

    def test_purge_without_purged_map_is_unexpected(self, couch: FakeCouch) -> None:
        couch.overrides[("POST", "/medic/_purge")] = httpx.Response(201, json={"ok": True})
        with pytest.raises(UnexpectedResponseError, match="purged"):
            CouchDB3DocumentStore(http(couch), "medic").purge({DocumentId("a"): (Revision("2-a"),)})

    def test_never_reads_database_root(self, couch: FakeCouch) -> None:
        store = CouchDB3DocumentStore(http(couch), "medic")
        store.database_info()
        store.fetch([DocumentId("a")])
        assert all(r.url.path != "/medic" for r in couch.requests)


class TestIndexMonitor:
    def test_view_state_from_design_info(self, couch: FakeCouch) -> None:
        (state,) = CouchDB3IndexMonitor(http(couch), "medic").observe([WatchedIndex.view("medic")])
        assert (state.updates_pending, state.update_seq, state.purge_seq) == (4, None, 7)
        assert (state.size_bytes, state.updater_running) == (4096, True)
        assert couch.requests[-1].url.path == "/medic/_design/medic/_info"

    def test_nouveau_state_from_nouveau_info(self, couch: FakeCouch) -> None:
        index = WatchedIndex.nouveau("medic", "contacts")
        (state,) = CouchDB3IndexMonitor(http(couch), "medic").observe([index])
        assert (state.updates_pending, state.update_seq, state.purge_seq) == (None, 90, 7)
        assert state.size_bytes == 8192
        assert couch.requests[-1].url.path == "/medic/_design/medic/_nouveau_info/contacts"

    def test_nouveau_accepts_clustered_sequences(self, couch: FakeCouch) -> None:
        couch.nouveau[("medic", "contacts")] = {"update_seq": "95-opaque", "purge_seq": "7-x"}
        index = WatchedIndex.nouveau("medic", "contacts")
        (state,) = CouchDB3IndexMonitor(http(couch), "medic").observe([index])
        assert (state.update_seq, state.purge_seq) == (95, 7)

    def test_unknown_design_document_is_unexpected(self, couch: FakeCouch) -> None:
        with pytest.raises(UnexpectedResponseError, match="404"):
            CouchDB3IndexMonitor(http(couch), "medic").observe([WatchedIndex.view("nope")])

    def test_malformed_view_info_is_unexpected(self, couch: FakeCouch) -> None:
        couch.overrides[("GET", "/medic/_design/medic/_info")] = httpx.Response(
            200, json={"view_index": {"purge_seq": 1}}
        )
        with pytest.raises(UnexpectedResponseError, match="updates_pending"):
            CouchDB3IndexMonitor(http(couch), "medic").observe([WatchedIndex.view("medic")])


class TestClusterHealth:
    def test_reports_every_node(self, couch: FakeCouch) -> None:
        health = CouchDB3ClusterHealth(http(couch)).cluster_health()
        assert health.all_nodes == ("couchdb@node1", "couchdb@node2")
        assert [n.name for n in health.nodes] == ["couchdb@node1", "couchdb@node2"]
        assert all(n.reachable for n in health.nodes)
        assert health.nodes[0].run_queue == 2
        assert health.nodes[0].memory_processes_bytes == 123456
        assert health.missing_nodes == ()

    def test_node_names_are_escaped(self, couch: FakeCouch) -> None:
        CouchDB3ClusterHealth(http(couch)).cluster_health()
        paths = [r.url.raw_path for r in couch.requests]
        assert b"/_node/couchdb%40node1/_system" in paths

    def test_unreachable_node_is_reported_not_raised(self, couch: FakeCouch) -> None:
        couch.down_nodes = {"couchdb@node2"}
        health = CouchDB3ClusterHealth(http(couch)).cluster_health()
        assert health.missing_nodes == ("couchdb@node2",)

    def test_node_missing_from_membership(self, couch: FakeCouch) -> None:
        couch.all_nodes = ["couchdb@node1"]
        health = CouchDB3ClusterHealth(http(couch)).cluster_health()
        assert health.missing_nodes == ("couchdb@node2",)

    def test_indexer_tasks(self, couch: FakeCouch) -> None:
        couch.active_tasks = [
            {
                "type": "indexer",
                "database": "shards/00000000-1fffffff/medic.1700000000",
                "design_document": "_design/medic",
                "progress": 10,
                "changes_done": 100,
                "total_changes": 1000,
            },
            {"type": "replication", "source": "x"},
        ]
        health = CouchDB3ClusterHealth(http(couch)).cluster_health()
        (task,) = health.indexer_tasks
        assert (task.design_document, task.total_changes, task.progress) == (
            "_design/medic",
            1000,
            10,
        )

    def test_membership_failure_is_unexpected(self, couch: FakeCouch) -> None:
        couch.overrides[("GET", "/_membership")] = httpx.Response(503, text="down")
        with pytest.raises(UnexpectedResponseError, match="503"):
            CouchDB3ClusterHealth(http(couch)).cluster_health()


class TestJsonHttp:
    def test_non_json_body_is_unexpected(self, couch: FakeCouch) -> None:
        with pytest.raises(UnexpectedResponseError, match="JSON"):
            http(couch).get("/medic")

    def test_transport_error_is_unexpected(self) -> None:
        def fail(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("connection refused", request=request)

        client = httpx.Client(base_url="https://x.example", transport=httpx.MockTransport(fail))
        with pytest.raises(UnexpectedResponseError, match="connection refused"):
            JsonHttp(client).get("/_membership")

    def test_errors_never_contain_credentials(self, couch: FakeCouch) -> None:
        couch.overrides[("GET", "/_membership")] = httpx.Response(500, text="boom")
        with pytest.raises(UnexpectedResponseError) as caught:
            http(couch).get("/_membership")
        assert "s3cret" not in str(caught.value)

    def test_wrong_credentials_are_unexpected(self, couch: FakeCouch) -> None:
        client = httpx.Client(
            base_url="https://cht.example.org", auth=("x", "y"), transport=couch.transport()
        )
        with pytest.raises(UnexpectedResponseError, match="401"):
            JsonHttp(client).get("/_membership")


class TestConcurrentFetch:
    def test_runs_up_to_the_concurrency_at_once_and_never_more(self) -> None:
        lock = threading.Lock()
        in_flight = peak = 0

        def handle(request: httpx.Request) -> httpx.Response:
            nonlocal in_flight, peak
            with lock:
                in_flight += 1
                peak = max(peak, in_flight)
            time.sleep(0.05)
            with lock:
                in_flight -= 1
            doc_id = request.url.path.rsplit("/", 1)[-1]
            return httpx.Response(200, json=[{"ok": {"_id": doc_id, "_rev": "1-x"}}])

        client = make_client("http://couch", "u", "p", 5.0, httpx.MockTransport(handle))
        store = CouchDB3DocumentStore(JsonHttp(client), "medic")
        ids = [DocumentId(f"d{i}") for i in range(12)]
        started = time.perf_counter()
        fetched = store.fetch(ids, concurrency=4)
        elapsed = time.perf_counter() - started
        assert peak == 4
        assert elapsed < 12 * 0.05
        assert list(fetched) == ids
        assert all(doc is not None for doc in fetched.values())

    def test_the_connection_pool_fits_the_highest_concurrency(self) -> None:
        assert POOL_LIMITS.max_connections is not None
        assert POOL_LIMITS.max_keepalive_connections is not None
        assert POOL_LIMITS.max_connections > MAX_FETCH_CONCURRENCY
        assert POOL_LIMITS.max_keepalive_connections > MAX_FETCH_CONCURRENCY

    def test_a_failed_fetch_fails_the_whole_fetch(self, couch: FakeCouch) -> None:
        couch.overrides[("GET", "/medic/b")] = httpx.Response(500, text="boom")
        store = CouchDB3DocumentStore(http(couch), "medic")
        with pytest.raises(UnexpectedResponseError, match="HTTP 500"):
            store.fetch([DocumentId("a"), DocumentId("b")], concurrency=2)


def all_docs_requests(couch: FakeCouch) -> list[httpx.Request]:
    return [r for r in couch.requests if r.url.path.endswith("/_all_docs")]


def single_requests(couch: FakeCouch) -> list[httpx.Request]:
    return [r for r in couch.requests if r.method == "GET" and "open_revs" in r.url.params]


class TestPresence:
    IDS = (DocumentId("a"), DocumentId("gone"), DocumentId("purged"))

    def test_bulk_checks_many_ids_in_one_request(self, couch: FakeCouch) -> None:
        check = CouchDB3DocumentStore(http(couch), "medic").presence(self.IDS)
        assert check.method == "bulk"
        assert check.presence == {
            "a": Presence(Revision("2-a"), deleted=False),
            "gone": Presence(Revision("2-g"), deleted=True),
            "purged": None,
        }
        (request,) = all_docs_requests(couch)
        assert json.loads(request.content) == {"keys": ["a", "gone", "purged"]}
        assert single_requests(couch) == []

    def test_falls_back_to_one_request_per_document_when_refused(self, couch: FakeCouch) -> None:
        couch.all_docs_refused = httpx.Response(
            404, text="<html>no</html>", headers={"content-type": "text/html"}
        )
        store = CouchDB3DocumentStore(http(couch), "medic")
        first = store.presence(self.IDS, concurrency=2)
        second = store.presence([DocumentId("b")])
        assert (first.method, second.method) == ("per_document", "per_document")
        assert first.presence == {
            "a": Presence(Revision("2-a"), deleted=False),
            "gone": Presence(Revision("2-g"), deleted=True),
            "purged": None,
        }
        assert second.presence == {"b": Presence(Revision("1-bc"), deleted=False)}
        assert len(all_docs_requests(couch)) == 1
        assert len(single_requests(couch)) == 4

    def test_a_failure_after_bulk_worked_is_unexpected(self, couch: FakeCouch) -> None:
        store = CouchDB3DocumentStore(http(couch), "medic")
        store.presence(self.IDS)
        couch.all_docs_refused = httpx.Response(500, json={"error": "internal"})
        with pytest.raises(UnexpectedResponseError):
            store.presence(self.IDS)

    def test_bulk_only_never_falls_back(self, couch: FakeCouch) -> None:
        couch.all_docs_refused = httpx.Response(403, json={"error": "forbidden"})
        store = CouchDB3DocumentStore(http(couch), "medic", presence_check=PresenceCheckMode.BULK)
        with pytest.raises(UnexpectedResponseError):
            store.presence(self.IDS)

    def test_per_document_only_never_asks_in_bulk(self, couch: FakeCouch) -> None:
        store = CouchDB3DocumentStore(
            http(couch), "medic", presence_check=PresenceCheckMode.PER_DOCUMENT
        )
        assert store.presence(self.IDS).method == "per_document"
        assert all_docs_requests(couch) == []

    @pytest.mark.parametrize(
        "rows",
        [
            [{"key": "a", "error": "not_found"}],
            [
                {"key": "gone", "error": "not_found"},
                {"key": "a", "error": "not_found"},
                {"key": "purged", "error": "not_found"},
            ],
            [
                {"key": "a", "error": "forbidden"},
                {"key": "gone", "error": "not_found"},
                {"key": "purged", "error": "not_found"},
            ],
            [
                {"id": "a", "key": "a", "value": {}},
                {"key": "gone", "error": "not_found"},
                {"key": "purged", "error": "not_found"},
            ],
        ],
    )
    def test_rows_that_do_not_answer_every_key_in_order_are_unexpected(
        self, couch: FakeCouch, rows: list[dict[str, object]]
    ) -> None:
        store = CouchDB3DocumentStore(http(couch), "medic")
        store.presence([DocumentId("b")])
        couch.all_docs_refused = httpx.Response(200, json={"rows": rows})
        with pytest.raises(UnexpectedResponseError):
            store.presence(self.IDS)

    def test_refuses_more_than_the_check_size(self, couch: FakeCouch) -> None:
        ids = [DocumentId(f"d{i}") for i in range(MAX_CHECK_SIZE + 1)]
        with pytest.raises(ValueError, match="at most"):
            CouchDB3DocumentStore(http(couch), "medic").presence(ids)

    def test_an_empty_check_sends_nothing(self, couch: FakeCouch) -> None:
        check = CouchDB3DocumentStore(http(couch), "medic").presence([])
        assert check.presence == {}
        assert couch.requests == []


def test_per_document_presence_reports_the_winning_revision(couch: FakeCouch) -> None:
    couch.documents["w"] = [
        FakeLeaf("2-zzz", {}, deleted=True),
        FakeLeaf("3-aaa", {"type": "x"}),
        FakeLeaf("10-abc", {"type": "x"}),
        FakeLeaf("10-abd", {"type": "x"}),
    ]
    store = CouchDB3DocumentStore(
        http(couch), "medic", presence_check=PresenceCheckMode.PER_DOCUMENT
    )
    assert store.presence([DocumentId("w")]).presence == {
        "w": Presence(Revision("10-abd"), deleted=False)
    }


class TestTransientFailures:
    """Read-only calls are retried after a transient failure; the purge request never is."""

    @staticmethod
    def retrying(couch: FakeCouch) -> tuple[JsonHttp, RetryRecorder]:
        recorder = RetryRecorder()
        policy = RetryPolicy(max_attempts=3, max_wait_seconds=5, first_delay_seconds=0)
        return JsonHttp(couch.client(), retry=policy, retries=recorder, sleep=lambda _: None), (
            recorder
        )

    def test_fetching_revisions_is_retried(self, couch: FakeCouch) -> None:
        couch.failures[("GET", "/medic/a")] = [httpx.Response(503, text="no server available")]
        http, recorder = self.retrying(couch)
        fetched = CouchDB3DocumentStore(http, "medic").fetch([DocumentId("a"), DocumentId("b")], 2)
        assert fetched[DocumentId("a")] is not None
        assert [r.operation for r in recorder.drain()] == ["GET /medic/a"]

    def test_database_info_is_retried(self, couch: FakeCouch) -> None:
        couch.failures[("POST", "/_dbs_info")] = [httpx.ConnectError]
        http, recorder = self.retrying(couch)
        assert CouchDB3DocumentStore(http, "medic").database_info().doc_count == 2
        assert len(recorder.drain()) == 1

    def test_existence_checks_are_retried(self, couch: FakeCouch) -> None:
        couch.failures[("POST", "/medic/_all_docs")] = [httpx.Response(504)]
        http, recorder = self.retrying(couch)
        check = CouchDB3DocumentStore(http, "medic").presence([DocumentId("a")])
        assert check.method == "bulk"
        assert len(recorder.drain()) == 1

    def test_index_state_is_retried(self, couch: FakeCouch) -> None:
        couch.failures[("GET", "/medic/_design/medic/_info")] = [httpx.ReadTimeout]
        http, recorder = self.retrying(couch)
        (state,) = CouchDB3IndexMonitor(http, "medic").observe([WatchedIndex.view("medic")])
        assert state.updates_pending == 4
        assert len(recorder.drain()) == 1

    def test_node_state_is_retried(self, couch: FakeCouch) -> None:
        couch.failures[("GET", "/_node/couchdb%40node1/_system")] = [httpx.Response(502)]
        http, recorder = self.retrying(couch)
        health = CouchDB3ClusterHealth(http).cluster_health()
        assert all(node.reachable for node in health.nodes)
        assert len(recorder.drain()) == 1

    def test_the_purge_request_is_never_retried(self, couch: FakeCouch) -> None:
        couch.failures[("POST", "/medic/_purge")] = [httpx.Response(503)]
        http, recorder = self.retrying(couch)
        with pytest.raises(UnexpectedResponseError, match="HTTP 503"):
            CouchDB3DocumentStore(http, "medic").purge({DocumentId("a"): (Revision("2-a"),)})
        assert len(couch.purge_requests()) == 1
        assert recorder.drain() == ()


class TestParallelProbes:
    """Index states and node states are read in parallel, and reported in their own order."""

    def test_index_states_are_read_at_once(self, couch: FakeCouch) -> None:
        couch.views = {name: {} for name in ("a", "b", "c", "d")}
        server = Overlap(couch.handle)
        client = httpx.Client(
            base_url="https://cht.example.org",
            auth=("purger", "s3cret"),
            transport=httpx.MockTransport(server.handle),
        )
        indexes = [WatchedIndex.view(name) for name in ("a", "b", "c", "d")]
        indexes.append(WatchedIndex.nouveau("medic", "contacts"))
        states = CouchDB3IndexMonitor(JsonHttp(client), "medic").observe(indexes)
        assert [state.index for state in states] == indexes
        assert server.peak == 5

    def test_a_failed_index_read_fails_the_observation(self, couch: FakeCouch) -> None:
        couch.overrides[("GET", "/medic/_design/medic/_info")] = httpx.Response(500)
        monitor = CouchDB3IndexMonitor(http(couch), "medic")
        with pytest.raises(UnexpectedResponseError, match="HTTP 500"):
            monitor.observe([WatchedIndex.nouveau("medic", "contacts"), WatchedIndex.view("medic")])

    def test_nodes_and_tasks_are_read_at_once(self, couch: FakeCouch) -> None:
        couch.all_nodes = couch.cluster_nodes = ["couchdb@n1", "couchdb@n2", "couchdb@n3"]
        server = Overlap(couch.handle)
        client = httpx.Client(
            base_url="https://cht.example.org",
            auth=("purger", "s3cret"),
            transport=httpx.MockTransport(server.handle),
        )
        health = CouchDB3ClusterHealth(JsonHttp(client)).cluster_health()
        assert [node.name for node in health.nodes] == couch.all_nodes
        assert server.peak == 4
