from __future__ import annotations

import time

from cht_purge.adapters.http import JsonHttp
from cht_purge.adapters.parallel import probe_pool
from cht_purge.application.ports import UnexpectedResponseError
from cht_purge.domain.health import ApplicationHealth, ProbeSample

MONITORING_PATH = "/api/v2/monitoring"


class CHTApplicationHealth:
    """Response time and error rate of the CHT API, plus the sentinel backlog it reports."""

    def __init__(self, http: JsonHttp, probe_paths: tuple[str, ...], probes_per_path: int) -> None:
        if probes_per_path < 1:
            raise ValueError("probes_per_path must be at least 1")
        self._http = http
        self._probe_paths = probe_paths
        self._probes_per_path = probes_per_path

    def application_health(self) -> ApplicationHealth:
        """The monitoring endpoint and every probe at once, each timed on its own."""
        paths = [path for path in self._probe_paths for _ in range(self._probes_per_path)]
        with probe_pool(len(paths) + 1) as pool:
            monitoring = pool.submit(self._monitoring)
            probes = tuple(pool.map(self._probe, paths))
            sample, backlog, version = monitoring.result()
        return ApplicationHealth((sample, *probes), backlog, version)

    def _probe(self, path: str) -> ProbeSample:
        result = self._http.probe(path)
        return ProbeSample(path, result.latency_ms, result.ok, result.detail)

    def _monitoring(self) -> tuple[ProbeSample, int | None, str | None]:
        started = time.perf_counter()
        try:
            response = self._http.get(MONITORING_PATH)
        except UnexpectedResponseError as error:
            latency_ms = (time.perf_counter() - started) * 1000
            return ProbeSample(MONITORING_PATH, latency_ms, False, str(error)), None, None
        body = response.body if isinstance(response.body, dict) else {}
        sentinel = body.get("sentinel")
        backlog = sentinel.get("backlog") if isinstance(sentinel, dict) else None
        version_block = body.get("version")
        version = version_block.get("app") if isinstance(version_block, dict) else None
        sample = ProbeSample(MONITORING_PATH, response.latency_ms, True, f"HTTP {response.status}")
        return (
            sample,
            backlog if isinstance(backlog, int) and not isinstance(backlog, bool) else None,
            version if isinstance(version, str) else None,
        )
