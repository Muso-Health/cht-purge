import httpx

from cht_purge.adapters.cht import CHTApplicationHealth
from cht_purge.adapters.http import JsonHttp

from .concurrency import Overlap
from .fake_couch import FakeCouch


def probe(
    couch: FakeCouch, paths: tuple[str, ...] = ("/api/info",), count: int = 2
) -> CHTApplicationHealth:
    return CHTApplicationHealth(JsonHttp(couch.client()), probe_paths=paths, probes_per_path=count)


def test_samples_every_probe_and_the_monitoring_endpoint() -> None:
    couch = FakeCouch()
    health = probe(couch).application_health()
    assert [s.target for s in health.samples] == ["/api/v2/monitoring", "/api/info", "/api/info"]
    assert all(s.ok for s in health.samples)
    assert health.error_rate == 0.0
    assert health.median_latency_ms is not None


def test_reads_sentinel_backlog_and_version() -> None:
    health = probe(FakeCouch()).application_health()
    assert health.sentinel_backlog == 3
    assert health.version == "5.3.3"


def test_failed_probe_counts_as_error_not_exception() -> None:
    couch = FakeCouch()
    couch.overrides[("GET", "/api/info")] = httpx.Response(503, text="unavailable")
    health = probe(couch, count=1).application_health()
    assert [s.ok for s in health.samples] == [True, False]
    assert "503" in health.samples[1].detail
    assert health.error_rate == 0.5


def test_probe_may_return_non_json() -> None:
    couch = FakeCouch()
    couch.overrides[("GET", "/")] = httpx.Response(200, text="<html></html>")
    health = probe(couch, paths=("/",), count=1).application_health()
    assert all(s.ok for s in health.samples)


def test_monitoring_failure_leaves_backlog_unknown() -> None:
    couch = FakeCouch()
    couch.overrides[("GET", "/api/v2/monitoring")] = httpx.Response(500, json={"error": "x"})
    health = probe(couch, count=1).application_health()
    assert health.sentinel_backlog is None
    assert health.version is None
    assert not health.samples[0].ok


def test_monitoring_without_sentinel_section() -> None:
    couch = FakeCouch(monitoring={"version": {"app": "4.0.0"}})
    health = probe(couch, count=1).application_health()
    assert health.sentinel_backlog is None
    assert health.version == "4.0.0"
    assert health.samples[0].ok


def test_transport_error_is_a_failed_sample() -> None:
    def fail(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out", request=request)

    client = httpx.Client(base_url="https://x.example", transport=httpx.MockTransport(fail))
    health = CHTApplicationHealth(JsonHttp(client), ("/api/info",), 1).application_health()
    assert health.error_rate == 1.0
    assert "timed out" in health.samples[1].detail


def test_the_monitoring_endpoint_and_probes_are_sampled_at_once() -> None:
    couch = FakeCouch()
    server = Overlap(couch.handle)
    client = httpx.Client(
        base_url="https://cht.example.org",
        auth=("purger", "s3cret"),
        transport=httpx.MockTransport(server.handle),
    )
    health = CHTApplicationHealth(
        JsonHttp(client), probe_paths=("/api/info", "/"), probes_per_path=2
    ).application_health()
    assert [s.target for s in health.samples] == [
        "/api/v2/monitoring",
        "/api/info",
        "/api/info",
        "/",
        "/",
    ]
    assert server.peak == 5
