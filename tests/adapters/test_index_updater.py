import threading
import time

import httpx
import pytest

from cht_purge.adapters.couchdb3 import CouchDB3IndexMonitor, CouchDB3IndexUpdater
from cht_purge.adapters.http import JsonHttp
from cht_purge.adapters.retries import RetryRecorder
from cht_purge.domain.indexes import ForcedUpdateResult, WatchedIndex
from cht_purge.domain.retry import RetryPolicy

from .fake_couch import BASE_URL, FakeCouch

VIEW = WatchedIndex.view("medic-sms")
NOUVEAU = WatchedIndex.nouveau("medic", "reports_by_freetext")
UPDATED, TIMED_OUT, FAILED = (
    ForcedUpdateResult.UPDATED,
    ForcedUpdateResult.TIMED_OUT,
    ForcedUpdateResult.FAILED,
)
DESIGN = "/medic/_design/medic-sms"
QUERY = f"{DESIGN}/_view/by_type"


@pytest.fixture
def couch() -> FakeCouch:
    return FakeCouch(
        purge_seq=4,
        views={"medic-sms": {"pending": 3, "purge_seq": 1}, "medic": {}},
        nouveau={("medic", "reports_by_freetext"): {"update_seq": 90, "purge_seq": 1}},
    )


def updater(couch: FakeCouch, retries: RetryRecorder | None = None) -> CouchDB3IndexUpdater:
    policy = RetryPolicy(max_attempts=5, max_wait_seconds=60, first_delay_seconds=1)
    http = JsonHttp(couch.client(), retry=policy, retries=retries, sleep=lambda _: None)
    return CouchDB3IndexUpdater(http, "medic")


def sent(couch: FakeCouch) -> list[tuple[str, str, dict[str, str]]]:
    return [(r.method, r.url.path, dict(r.url.params)) for r in couch.requests]


def test_a_view_group_is_updated_by_querying_one_of_its_views(couch: FakeCouch) -> None:
    (update,) = updater(couch).update([VIEW], 20.0)
    assert (update.index, update.result, update.refused) == (VIEW, UPDATED, False)
    assert sent(couch) == [
        ("GET", DESIGN, {}),
        ("GET", QUERY, {"limit": "0", "reduce": "false", "update": "true"}),
    ]
    (state,) = CouchDB3IndexMonitor(JsonHttp(couch.client()), "medic").observe([VIEW])
    assert (state.updates_pending, state.purge_seq) == (0, 4)


def test_a_nouveau_index_is_updated_by_a_search(couch: FakeCouch) -> None:
    (update,) = updater(couch).update([NOUVEAU], 20.0)
    assert update.result is UPDATED
    path = "/medic/_design/medic/_nouveau/reports_by_freetext"
    assert sent(couch) == [("GET", path, {"q": "*:*", "limit": "1", "update": "true"})]


def test_the_view_is_looked_up_once_and_lib_is_not_a_view(couch: FakeCouch) -> None:
    couch.view_functions["medic-sms"] = {"lib": {"x": "..."}, "zeta": {}, "alpha": {}}
    target = updater(couch)
    target.update([VIEW], 20.0)
    target.update([VIEW], 20.0)
    assert [r.url.path for r in couch.requests] == [
        DESIGN,
        f"{DESIGN}/_view/zeta",
        f"{DESIGN}/_view/zeta",
    ]


def test_names_are_escaped(couch: FakeCouch) -> None:
    couch.view_functions["medic-sms"] = {"by/type": {}}
    updater(couch).update([VIEW], 20.0)
    assert couch.requests[-1].url.raw_path.startswith(f"{DESIGN}/_view/by%2Ftype?".encode())


def test_a_failed_lookup_is_tried_again_the_next_time(couch: FakeCouch) -> None:
    couch.failures["GET", DESIGN] = [httpx.Response(503)]
    target = updater(couch)
    assert target.update([VIEW], 20.0)[0].result is FAILED
    assert target.update([VIEW], 20.0)[0].result is UPDATED


@pytest.mark.parametrize("ddoc", [{}, {"lib": {}}])
def test_a_design_document_without_views_is_refused(
    couch: FakeCouch, ddoc: dict[str, object]
) -> None:
    couch.view_functions["medic-sms"] = ddoc
    (update,) = updater(couch).update([VIEW], 20.0)
    assert (update.result, update.refused) == (FAILED, True)
    assert "no view" in update.detail


@pytest.mark.parametrize("status", [401, 403, 404])
@pytest.mark.parametrize("path", [DESIGN, QUERY])
def test_a_refusal_is_told_apart(couch: FakeCouch, status: int, path: str) -> None:
    couch.overrides["GET", path] = httpx.Response(status, text="<html>no</html>")
    (update,) = updater(couch).update([VIEW], 20.0)
    assert (update.result, update.refused) == (FAILED, True)
    assert f"HTTP {status}" in update.detail


@pytest.mark.parametrize("answer", [httpx.Response(500), httpx.ConnectError, httpx.Response(400)])
def test_a_failure_is_reported_and_never_retried(
    couch: FakeCouch, answer: httpx.Response | type[httpx.TransportError]
) -> None:
    couch.failures["GET", QUERY] = [answer]
    retries = RetryRecorder()
    (update,) = updater(couch, retries).update([VIEW], 20.0)
    assert (update.result, update.refused) == (FAILED, False)
    assert [r.url.path for r in couch.requests] == [DESIGN, QUERY]
    assert retries.drain() == ()


def test_a_timeout_is_reported_and_never_retried(couch: FakeCouch) -> None:
    couch.failures["GET", QUERY] = [httpx.ReadTimeout]
    (update,) = updater(couch).update([VIEW], 20.0)
    assert (update.result, update.refused) == (TIMED_OUT, False)
    assert [r.url.path for r in couch.requests] == [DESIGN, QUERY]


def test_requests_carry_their_own_timeout(couch: FakeCouch) -> None:
    updater(couch).update([VIEW, NOUVEAU], 7.0)
    for request in couch.requests:
        assert 0 < request.extensions["timeout"]["read"] <= 7.0


def test_results_keep_the_order_and_one_failure_spares_the_others(couch: FakeCouch) -> None:
    couch.failures["GET", QUERY] = [httpx.ReadTimeout]
    updates = updater(couch).update([VIEW, NOUVEAU], 20.0)
    assert [(u.index, u.result) for u in updates] == [(VIEW, TIMED_OUT), (NOUVEAU, UPDATED)]


def test_indexes_given_together_are_updated_at_once() -> None:
    together = threading.Barrier(2, timeout=5)

    def handle(request: httpx.Request) -> httpx.Response:
        together.wait()
        time.sleep(0.01)
        return httpx.Response(200, json={"hits": []})

    client = httpx.Client(base_url=BASE_URL, transport=httpx.MockTransport(handle))
    indexes = [WatchedIndex.nouveau("medic", name) for name in ("a", "b")]
    updates = CouchDB3IndexUpdater(JsonHttp(client), "medic").update(indexes, 20.0)
    assert [u.result for u in updates] == [UPDATED, UPDATED]
    assert all(u.seconds > 0 for u in updates)
