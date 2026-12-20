from collections.abc import Callable

import httpx
import pytest

from cht_purge.adapters.http import JsonHttp
from cht_purge.adapters.retries import RetryRecorder
from cht_purge.application.ports import UnexpectedResponseError
from cht_purge.domain.retry import Retry, RetryPolicy

POLICY = RetryPolicy(max_attempts=3, max_wait_seconds=10, first_delay_seconds=0.5)

type Step = httpx.Response | Callable[[httpx.Request], httpx.Response]


def timeout(request: httpx.Request) -> httpx.Response:
    raise httpx.ReadTimeout("", request=request)


def refused(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("connection refused", request=request)


class Scripted:
    """Answers each request with the next step, then with 200 {"ok": true}."""

    def __init__(self, *steps: Step) -> None:
        self.steps = list(steps)
        self.requests: list[httpx.Request] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if not self.steps:
            return httpx.Response(200, json={"ok": True})
        step = self.steps.pop(0)
        return step(request) if callable(step) else step


def make(
    server: Scripted, policy: RetryPolicy = POLICY
) -> tuple[JsonHttp, RetryRecorder, list[float]]:
    client = httpx.Client(
        base_url="https://cht.example.org", transport=httpx.MockTransport(server.handle)
    )
    recorder = RetryRecorder()
    sleeps: list[float] = []
    return JsonHttp(client, retry=policy, retries=recorder, sleep=sleeps.append), recorder, sleeps


class TestReadOnlyRequests:
    @pytest.mark.parametrize("status", [500, 502, 503, 504])
    def test_a_server_or_gateway_failure_is_retried(self, status: int) -> None:
        server = Scripted(httpx.Response(status, text="no backend"))
        http, recorder, sleeps = make(server)
        assert http.get("/medic/a").body == {"ok": True}
        assert len(server.requests) == 2
        assert sleeps == [0.5]
        assert recorder.drain() == (Retry("GET /medic/a", 1, f"HTTP {status} no backend", 0.5),)

    @pytest.mark.parametrize("failure", [timeout, refused])
    def test_timeouts_and_connection_errors_are_retried(
        self, failure: Callable[[httpx.Request], httpx.Response]
    ) -> None:
        server = Scripted(failure, failure)
        http, recorder, sleeps = make(server)
        assert http.get("/_membership").status == 200
        assert sleeps == [0.5, 1.0]
        assert [r.attempt for r in recorder.drain()] == [1, 2]

    def test_a_persistent_failure_raises_after_the_last_attempt(self) -> None:
        server = Scripted(*[httpx.Response(503, text="down")] * 5)
        http, recorder, _ = make(server)
        with pytest.raises(UnexpectedResponseError, match=r"HTTP 503 down \(3 attempts\)"):
            http.get("/medic/a")
        assert len(server.requests) == 3
        assert len(recorder.drain()) == 2

    def test_the_total_wait_is_bounded(self) -> None:
        server = Scripted(*[httpx.Response(503)] * 9)
        policy = RetryPolicy(max_attempts=9, max_wait_seconds=1.2, first_delay_seconds=0.5)
        http, _, sleeps = make(server, policy)
        with pytest.raises(UnexpectedResponseError):
            http.get("/medic/a")
        assert sleeps == [0.5, 0.7]

    def test_the_proxy_generic_server_error_is_retried(self) -> None:
        server = Scripted(httpx.Response(500, json={"code": 500, "error": "Server error"}))
        http, recorder, _ = make(server)
        assert http.get("/medic/_design/medic/_info").status == 200
        (retry,) = recorder.drain()
        assert retry.reason == 'HTTP 500 {"code":500,"error":"Server error"}'

    def test_a_persistent_server_error_raises_after_the_last_attempt(self) -> None:
        server = Scripted(*[httpx.Response(500, text="Server error")] * 5)
        http, recorder, _ = make(server)
        with pytest.raises(UnexpectedResponseError, match=r"HTTP 500 Server error \(3 attempts\)"):
            http.get("/medic/_design/medic/_info")
        assert len(server.requests) == 3
        assert len(recorder.drain()) == 2

    @pytest.mark.parametrize("status", [400, 401, 403, 404, 501])
    def test_other_errors_are_not_retried(self, status: int) -> None:
        server = Scripted(httpx.Response(status, json={"error": "x"}))
        http, recorder, sleeps = make(server)
        with pytest.raises(UnexpectedResponseError, match=f"HTTP {status}"):
            http.get("/medic/a")
        assert len(server.requests) == 1
        assert (recorder.drain(), sleeps) == ((), [])

    def test_an_expected_status_is_an_answer_not_a_failure(self) -> None:
        server = Scripted(httpx.Response(404, json={"error": "not_found"}))
        http, recorder, _ = make(server)
        assert http.get("/medic/a", expected=(200, 404)).status == 404
        assert recorder.drain() == ()

    def test_a_read_only_post_is_retried(self) -> None:
        server = Scripted(httpx.Response(503))
        http, recorder, _ = make(server)
        assert http.post("/_dbs_info", {"keys": ["medic"]}, read_only=True).status == 200
        assert len(server.requests) == 2
        assert server.requests[1].content == server.requests[0].content
        assert len(recorder.drain()) == 1

    def test_without_a_policy_nothing_is_retried(self) -> None:
        server = Scripted(httpx.Response(503))
        client = httpx.Client(
            base_url="https://cht.example.org", transport=httpx.MockTransport(server.handle)
        )
        with pytest.raises(UnexpectedResponseError):
            JsonHttp(client).get("/medic/a")
        assert len(server.requests) == 1


class TestWritingRequests:
    @pytest.mark.parametrize(
        "failure",
        [
            httpx.Response(500),
            httpx.Response(502),
            httpx.Response(503),
            httpx.Response(504),
            timeout,
        ],
    )
    def test_a_post_that_writes_is_never_retried(self, failure: Step) -> None:
        server = Scripted(failure)
        http, recorder, sleeps = make(server)
        with pytest.raises(UnexpectedResponseError):
            http.post("/medic/_purge", {"a": ["1-a"]}, expected=(201, 202))
        assert len(server.requests) == 1
        assert (recorder.drain(), sleeps) == ((), [])


class TestProbes:
    def test_a_transient_probe_failure_is_retried_and_counted(self) -> None:
        server = Scripted(httpx.Response(503), httpx.Response(200, json={}))
        http, recorder, _ = make(server)
        result = http.probe("/api/info")
        assert (result.ok, result.status) == (True, 200)
        assert len(recorder.drain()) == 1

    def test_a_persistent_probe_failure_is_a_failed_sample(self) -> None:
        server = Scripted(*[httpx.Response(503, text="down")] * 3)
        http, _, _ = make(server)
        result = http.probe("/api/info")
        assert (result.ok, result.status) == (False, 503)
        assert "3 attempts" in result.detail

    def test_a_probe_that_cannot_connect_is_a_failed_sample(self) -> None:
        server = Scripted(refused, refused, refused)
        http, _, _ = make(server)
        result = http.probe("/api/info")
        assert (result.ok, result.status) == (False, None)
        assert "connection refused" in result.detail


class TestRecorder:
    def test_reports_each_retry_once_and_to_the_listener(self) -> None:
        heard: list[Retry] = []
        recorder = RetryRecorder(on_retry=heard.append)
        retry = Retry("GET /x", 1, "HTTP 503", 0.5)
        recorder.record(retry)
        assert heard == [retry]
        assert recorder.drain() == (retry,)
        assert recorder.drain() == ()
