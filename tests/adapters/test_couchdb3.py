import json
import threading
import time
from datetime import UTC, datetime
from typing import ClassVar

import httpx
import pytest

from cht_purge.adapters.couchdb3 import (
    CouchDB3ClusterHealth,
    CouchDB3DocumentStore,
    CouchDB3IndexMonitor,
    FetchMethod,
    PresenceCheckMode,
)
from cht_purge.adapters.http import POOL_LIMITS, JsonHttp, make_client
from cht_purge.adapters.retries import RetryRecorder
from cht_purge.application.ports import UnexpectedResponseError
from cht_purge.domain.batch import PurgeLimits
from cht_purge.domain.health import CompactionKind, TaskKind
from cht_purge.domain.identifiers import DocumentId, Revision
from cht_purge.domain.indexes import WatchedIndex
from cht_purge.domain.pace import MAX_FETCH_CONCURRENCY
from cht_purge.domain.retry import RetryPolicy
from cht_purge.domain.verification import MAX_CHECK_SIZE, Presence

from .concurrency import Overlap
from .fake_couch import FakeCouch, FakeLeaf

PER_DOCUMENT = FetchMethod.PER_DOCUMENT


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
        assert (info.file_bytes, info.active_bytes) == (9000, 6000)
        request = couch.requests[-1]
        assert (request.method, request.url.path) == ("POST", "/_dbs_info")

    def test_database_sizes_are_optional(self, couch: FakeCouch) -> None:
        couch.database_sizes = {"file": 9000}
        info = CouchDB3DocumentStore(http(couch), "medic").database_info()
        assert (info.file_bytes, info.active_bytes) == (9000, None)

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
        CouchDB3DocumentStore(http(couch), "medic", fetch=PER_DOCUMENT).fetch([DocumentId("a")])
        request = couch.requests[-1]
        assert request.url.params["open_revs"] == "all"
        assert request.headers["accept"] == "application/json"

    def test_fetch_escapes_document_ids(self, couch: FakeCouch) -> None:
        couch.documents["a/b c"] = [FakeLeaf("1-x", {"type": "data_record"})]
        fetched = CouchDB3DocumentStore(http(couch), "medic", fetch=PER_DOCUMENT).fetch(
            [DocumentId("a/b c")]
        )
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
        doc = CouchDB3DocumentStore(http(couch), "medic", fetch=PER_DOCUMENT).fetch(
            [DocumentId("a")]
        )[DocumentId("a")]
        assert doc is not None
        assert doc.revisions == ("2-a",)

    def test_empty_open_revs_means_missing(self, couch: FakeCouch) -> None:
        couch.overrides[("GET", "/medic/a")] = httpx.Response(200, json=[])
        fetched = CouchDB3DocumentStore(http(couch), "medic", fetch=PER_DOCUMENT).fetch(
            [DocumentId("a")]
        )
        assert fetched[DocumentId("a")] is None

    def test_purge_sends_all_revisions_and_returns_confirmation(self, couch: FakeCouch) -> None:
        store = CouchDB3DocumentStore(http(couch), "medic")
        response = store.purge({DocumentId("a"): (Revision("2-a"), Revision("3-ad"))})
        assert response.http_status == 201
        assert response.purged == {DocumentId("a"): (Revision("2-a"), Revision("3-ad"))}
        assert "a" not in couch.documents
        assert couch.purge_seq == 1
        assert response.latency_ms >= 0

    def test_purge_refuses_more_than_the_largest_batch(self, couch: FakeCouch) -> None:
        store = CouchDB3DocumentStore(http(couch), "medic")
        request = {DocumentId(f"d{i}"): (Revision("1-x"),) for i in range(1001)}
        with pytest.raises(ValueError, match="1000"):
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
        assert state.active_bytes == 2048
        assert couch.requests[-1].url.path == "/medic/_design/medic/_info"

    def test_a_view_index_says_whether_it_is_being_compacted(self, couch: FakeCouch) -> None:
        monitor = CouchDB3IndexMonitor(http(couch), "medic")
        assert monitor.observe([WatchedIndex.view("medic")])[0].compacting is False
        couch.views["medic"] = {"compacting": True}
        assert monitor.observe([WatchedIndex.view("medic")])[0].compacting is True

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

    def test_active_tasks_of_every_shape(self, couch: FakeCouch) -> None:
        couch.active_tasks = list(COUCHDB3_ACTIVE_TASKS)
        tasks = CouchDB3ClusterHealth(http(couch)).cluster_health().active_tasks
        assert [(t.type, t.kind) for t in tasks] == [
            ("indexer", TaskKind.INDEXER),
            ("search_indexer", TaskKind.SEARCH_INDEXER),
            ("view_compaction", TaskKind.VIEW_COMPACTION),
            ("database_compaction", TaskKind.DATABASE_COMPACTION),
            ("replication", TaskKind.REPLICATION),
            ("reshard_job", TaskKind.OTHER),
        ]
        indexer, search, view, database, replication, other = tasks
        assert (indexer.design_document, indexer.total_changes, indexer.progress) == (
            "_design/medic",
            1000,
            10,
        )
        assert indexer.node == "couchdb@node1"
        assert (search.design_document, search.index) == ("_design/medic", "contacts_by_freetext")
        assert (view.design_document, view.phase, view.changes_done, view.total_changes) == (
            "_design/medic-client",
            "ids",
            347_604,
            55_988_339,
        )
        assert (database.database, database.phase, database.design_document) == (
            "shards/00000000-1fffffff/medic.1700000000",
            "document_copy",
            None,
        )
        assert replication.database is None
        assert replication.detail == "source http://a/x -> target http://b/y"
        assert other.database == "shards/00000000-1fffffff/medic.1700000000"

    def test_active_tasks_alone_is_one_request(self, couch: FakeCouch) -> None:
        couch.active_tasks = list(COUCHDB3_ACTIVE_TASKS[2:3])
        (task,) = CouchDB3ClusterHealth(http(couch)).active_tasks()
        assert task.compaction is CompactionKind.INDEX
        assert [r.url.path for r in couch.requests] == ["/_active_tasks"]

    def test_a_task_carries_its_update_time_and_the_server_clock(self, couch: FakeCouch) -> None:
        couch.active_tasks = list(COUCHDB3_ACTIVE_TASKS[:1])
        couch.date = "Tue, 14 Nov 2023 22:20:00 GMT"
        (task,) = CouchDB3ClusterHealth(http(couch)).active_tasks()
        assert task.updated_on == datetime.fromtimestamp(1700000010, UTC)
        assert task.reported_at == datetime(2023, 11, 14, 22, 20, tzinfo=UTC)
        assert task.idle_seconds == 1700000400 - 1700000010

    @pytest.mark.parametrize("date", [None, "yesterday", ""])
    def test_without_a_readable_server_clock_idle_time_is_unknown(
        self, couch: FakeCouch, date: str | None
    ) -> None:
        couch.active_tasks = list(COUCHDB3_ACTIVE_TASKS[:1])
        couch.date = date
        (task,) = CouchDB3ClusterHealth(http(couch)).active_tasks()
        assert task.updated_on is not None
        assert task.reported_at is None
        assert task.idle_seconds is None

    @pytest.mark.parametrize("updated_on", ["soon", 10**30])
    def test_a_task_without_a_usable_update_time_has_none(
        self, couch: FakeCouch, updated_on: object
    ) -> None:
        couch.active_tasks = [{"type": "database_compaction", "updated_on": updated_on}]
        couch.date = "Tue, 14 Nov 2023 22:20:00 GMT"
        (task,) = CouchDB3ClusterHealth(http(couch)).active_tasks()
        assert task.updated_on is None
        assert task.idle_seconds is None

    def test_odd_task_fields_never_fail_the_probe(self, couch: FakeCouch) -> None:
        couch.active_tasks = [
            {"database": 3, "total_changes": "many", "phase": ["x"]},
            {"type": "indexer", "design_document": None, "progress": True},
        ]
        tasks = CouchDB3ClusterHealth(http(couch)).cluster_health().active_tasks
        assert [(t.type, t.database, t.total_changes, t.phase) for t in tasks] == [
            ("unknown", None, None, None),
            ("indexer", None, None, None),
        ]
        assert tasks[1].progress is None

    def test_membership_failure_is_unexpected(self, couch: FakeCouch) -> None:
        couch.overrides[("GET", "/_membership")] = httpx.Response(503, text="down")
        with pytest.raises(UnexpectedResponseError, match="503"):
            CouchDB3ClusterHealth(http(couch)).cluster_health()


COUCHDB3_ACTIVE_TASKS = (
    {
        "node": "couchdb@node1",
        "pid": "<0.1.0>",
        "type": "indexer",
        "database": "shards/00000000-1fffffff/medic.1700000000",
        "design_document": "_design/medic",
        "indexer_pid": "<0.2.0>",
        "progress": 10,
        "changes_done": 100,
        "total_changes": 1000,
        "started_on": 1700000000,
        "updated_on": 1700000010,
    },
    {
        "node": "couchdb@node1",
        "pid": "<0.3.0>",
        "type": "search_indexer",
        "database": "shards/00000000-1fffffff/medic.1700000000",
        "design_document": "_design/medic",
        "index": "contacts_by_freetext",
        "progress": 0,
        "changes_done": 0,
        "total_changes": 12,
        "started_on": 1700000000,
        "updated_on": 1700000000,
    },
    {
        "node": "couchdb@node2",
        "pid": "<0.4.0>",
        "type": "view_compaction",
        "database": "shards/e0000000-ffffffff/medic.1700000000",
        "design_document": "_design/medic-client",
        "phase": "ids",
        "progress": 0,
        "changes_done": 347604,
        "total_changes": 55988339,
        "started_on": 1700000000,
        "updated_on": 1700000100,
    },
    {
        "node": "couchdb@node2",
        "pid": "<0.5.0>",
        "type": "database_compaction",
        "database": "shards/00000000-1fffffff/medic.1700000000",
        "phase": "document_copy",
        "progress": 42,
        "changes_done": 4200,
        "total_changes": 10000,
        "started_on": 1700000000,
        "updated_on": 1700000100,
    },
    {
        "node": "couchdb@node1",
        "pid": "<0.6.0>",
        "type": "replication",
        "replication_id": "abc+continuous",
        "doc_id": "rep1",
        "source": "http://a/x",
        "target": "http://b/y",
        "continuous": True,
        "docs_read": 5,
        "changes_pending": 0,
        "started_on": 1700000000,
        "updated_on": 1700000100,
    },
    {
        "node": "couchdb@node1",
        "pid": "<0.7.0>",
        "type": "reshard_job",
        "database": "shards/00000000-1fffffff/medic.1700000000",
        "started_on": 1700000000,
        "updated_on": 1700000100,
    },
)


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
        store = CouchDB3DocumentStore(http(couch), "medic", fetch=PER_DOCUMENT)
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
        fetched = CouchDB3DocumentStore(http, "medic", fetch=PER_DOCUMENT).fetch(
            [DocumentId("a"), DocumentId("b")], 2
        )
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

    def test_a_proxy_server_error_on_an_index_state_is_retried(self, couch: FakeCouch) -> None:
        couch.failures[("GET", "/medic/_design/medic/_info")] = [
            httpx.Response(500, json={"code": 500, "error": "Server error"})
        ]
        http, recorder = self.retrying(couch)
        (state,) = CouchDB3IndexMonitor(http, "medic").observe([WatchedIndex.view("medic")])
        assert state.updates_pending == 4
        (retry,) = recorder.drain()
        assert retry.operation == "GET /medic/_design/medic/_info"
        assert retry.reason.startswith("HTTP 500")

    def test_a_persistent_server_error_on_an_index_state_is_unexpected(
        self, couch: FakeCouch
    ) -> None:
        couch.failures[("GET", "/medic/_design/medic/_info")] = [httpx.Response(500)] * 3
        http, recorder = self.retrying(couch)
        with pytest.raises(UnexpectedResponseError, match=r"HTTP 500 \(3 attempts\)"):
            CouchDB3IndexMonitor(http, "medic").observe([WatchedIndex.view("medic")])
        assert len(recorder.drain()) == 2

    def test_node_state_is_retried(self, couch: FakeCouch) -> None:
        couch.failures[("GET", "/_node/couchdb%40node1/_system")] = [httpx.Response(502)]
        http, recorder = self.retrying(couch)
        health = CouchDB3ClusterHealth(http).cluster_health()
        assert all(node.reachable for node in health.nodes)
        assert len(recorder.drain()) == 1

    @pytest.mark.parametrize("status", [500, 503])
    def test_the_purge_request_is_never_retried(self, couch: FakeCouch, status: int) -> None:
        couch.failures[("POST", "/medic/_purge")] = [httpx.Response(status)]
        http, recorder = self.retrying(couch)
        with pytest.raises(UnexpectedResponseError, match=f"HTTP {status}"):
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


class TestPurgeLimits:
    def test_defaults_when_the_keys_are_not_set(self, couch: FakeCouch) -> None:
        assert CouchDB3DocumentStore(http(couch), "medic").purge_limits() == PurgeLimits(100, 1000)

    def test_the_lowest_value_of_every_node(self, couch: FakeCouch) -> None:
        couch.purge_config = {
            "couchdb@node1": {"max_document_id_number": "500", "max_revisions_number": "5000"},
            "couchdb@node2": {"max_document_id_number": "300"},
        }
        limits = CouchDB3DocumentStore(http(couch), "medic").purge_limits()
        assert limits == PurgeLimits(300, 1000)
        asked = {r.url.raw_path.decode() for r in couch.requests if "_config" in r.url.path}
        assert "/_node/couchdb%40node2/_config/purge/max_document_id_number" in asked

    @pytest.mark.parametrize("status", [401, 403, 404])
    def test_unknown_when_the_settings_cannot_be_read(self, couch: FakeCouch, status: int) -> None:
        couch.config_refused = httpx.Response(status, json={"error": "forbidden"})
        assert CouchDB3DocumentStore(http(couch), "medic").purge_limits() == PurgeLimits()

    def test_unknown_when_a_value_is_not_a_number(self, couch: FakeCouch) -> None:
        couch.purge_config = {"couchdb@node1": {"max_document_id_number": "many"}}
        limits = CouchDB3DocumentStore(http(couch), "medic").purge_limits()
        assert limits.max_document_ids is None

    def test_a_purge_request_follows_the_server_limit(self, couch: FakeCouch) -> None:
        couch.documents = {f"d{i}": [FakeLeaf("1-x", {})] for i in range(150)}
        couch.purge_config = {
            node: {"max_document_id_number": "200"} for node in couch.cluster_nodes
        }
        request = {DocumentId(f"d{i}"): (Revision("1-x"),) for i in range(150)}
        response = CouchDB3DocumentStore(http(couch), "medic").purge(request)
        assert len(response.purged) == 150


class TestBulkFetch:
    IDS: ClassVar[list[DocumentId]] = [
        DocumentId("a"),
        DocumentId("b"),
        DocumentId("missing"),
        DocumentId("gone"),
    ]

    def test_bulk_gives_what_one_request_per_document_gives(self, couch: FakeCouch) -> None:
        bulk = CouchDB3DocumentStore(http(couch), "medic", fetch=FetchMethod.BULK)
        single = CouchDB3DocumentStore(http(couch), "medic", fetch=FetchMethod.PER_DOCUMENT)
        assert bulk.fetch(self.IDS) == single.fetch(self.IDS)
        assert [r.url.path for r in couch.requests].count("/medic/_bulk_get") == 1

    def test_large_batches_are_fetched_in_several_bulk_requests(self, couch: FakeCouch) -> None:
        couch.documents = {f"d{i}": [FakeLeaf("1-x", {})] for i in range(250)}
        store = CouchDB3DocumentStore(http(couch), "medic", fetch=FetchMethod.BULK)
        ids = [DocumentId(f"d{i}") for i in range(250)]
        fetched = store.fetch(ids, concurrency=3)
        assert list(fetched) == ids
        bulk = [r for r in couch.requests if r.url.path == "/medic/_bulk_get"]
        assert sorted(len(json.loads(r.content)["docs"]) for r in bulk) == [50, 100, 100]

    def test_auto_falls_back_to_one_request_per_document(self, couch: FakeCouch) -> None:
        couch.bulk_get_refused = httpx.Response(400, json={"error": "bad_request"})
        store = CouchDB3DocumentStore(http(couch), "medic")
        fetched = store.fetch(self.IDS)
        assert fetched[DocumentId("missing")] is None
        assert fetched[DocumentId("a")] is not None
        store.fetch(self.IDS)
        assert [r.url.path for r in couch.requests].count("/medic/_bulk_get") == 1
        assert store.fetch_method == "per_document"

    def test_auto_keeps_bulk_once_it_worked(self, couch: FakeCouch) -> None:
        store = CouchDB3DocumentStore(http(couch), "medic")
        store.fetch(self.IDS)
        couch.bulk_get_refused = httpx.Response(400, json={"error": "bad_request"})
        with pytest.raises(UnexpectedResponseError, match="HTTP 400"):
            store.fetch(self.IDS)

    def test_bulk_only_never_falls_back(self, couch: FakeCouch) -> None:
        couch.bulk_get_refused = httpx.Response(400, json={"error": "bad_request"})
        store = CouchDB3DocumentStore(http(couch), "medic", fetch=FetchMethod.BULK)
        with pytest.raises(UnexpectedResponseError):
            store.fetch(self.IDS)

    @pytest.mark.parametrize(
        "body",
        [
            {"results": []},
            {"results": [{"id": "x", "docs": [{"ok": {"_id": "x", "_rev": "1-x"}}]}]},
            {"results": [{"id": "a", "docs": [{"error": {"error": "forbidden"}}]}]},
            {"rows": []},
        ],
    )
    def test_an_answer_outside_the_contract_is_unexpected(
        self, couch: FakeCouch, body: dict[str, object]
    ) -> None:
        couch.overrides[("POST", "/medic/_bulk_get")] = httpx.Response(200, json=body)
        store = CouchDB3DocumentStore(http(couch), "medic", fetch=FetchMethod.BULK)
        with pytest.raises(UnexpectedResponseError, match="_bulk_get"):
            store.fetch([DocumentId("a")])

    def test_bulk_fetch_is_retried_as_a_read(self, couch: FakeCouch) -> None:
        couch.failures[("POST", "/medic/_bulk_get")] = [httpx.Response(503)]
        recorder = RetryRecorder()
        retrying = JsonHttp(
            couch.client(),
            retry=RetryPolicy(3, 5, 0),
            retries=recorder,
            sleep=lambda _: None,
        )
        store = CouchDB3DocumentStore(retrying, "medic", fetch=FetchMethod.BULK)
        assert store.fetch([DocumentId("a")])[DocumentId("a")] is not None
        assert len(recorder.drain()) == 1


class TestNoFallbackWhileUnavailable:
    """A server that is briefly unavailable has not refused the bulk endpoint."""

    def test_fetch_keeps_bulk(self, couch: FakeCouch) -> None:
        couch.failures[("POST", "/medic/_bulk_get")] = [httpx.Response(503)]
        store = CouchDB3DocumentStore(http(couch), "medic")
        with pytest.raises(UnexpectedResponseError, match="HTTP 503"):
            store.fetch([DocumentId("a")])
        assert store.fetch_method == "bulk"
        assert store.fetch([DocumentId("a")])[DocumentId("a")] is not None

    def test_a_server_error_keeps_bulk(self, couch: FakeCouch) -> None:
        couch.failures[("POST", "/medic/_bulk_get")] = [httpx.Response(500)]
        store = CouchDB3DocumentStore(http(couch), "medic")
        with pytest.raises(UnexpectedResponseError, match="HTTP 500"):
            store.fetch([DocumentId("a")])
        assert store.fetch_method == "bulk"

    def test_presence_keeps_bulk(self, couch: FakeCouch) -> None:
        couch.failures[("POST", "/medic/_all_docs")] = [httpx.ConnectError]
        store = CouchDB3DocumentStore(http(couch), "medic")
        with pytest.raises(UnexpectedResponseError):
            store.presence([DocumentId("a")])
        assert store.presence([DocumentId("a")]).method == "bulk"
