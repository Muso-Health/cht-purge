"""A thin JSON-over-HTTP wrapper that turns every deviation into UnexpectedResponseError."""

from __future__ import annotations

import time
from collections.abc import Collection, Mapping
from dataclasses import dataclass

import httpx

from cht_purge import __version__
from cht_purge.application.ports import UnexpectedResponseError
from cht_purge.domain.pace import MAX_FETCH_CONCURRENCY

USER_AGENT = f"cht-purge/{__version__}"


@dataclass(frozen=True)
class JsonResponse:
    status: int
    body: object
    latency_ms: float


POOL_LIMITS = httpx.Limits(
    max_connections=MAX_FETCH_CONCURRENCY + 4,
    max_keepalive_connections=MAX_FETCH_CONCURRENCY + 4,
    keepalive_expiry=30.0,
)


def make_client(
    base_url: str,
    username: str,
    password: str,
    timeout_seconds: float,
    transport: httpx.BaseTransport | None = None,
) -> httpx.Client:
    return httpx.Client(
        transport=transport,
        base_url=base_url,
        auth=httpx.BasicAuth(username, password),
        timeout=timeout_seconds,
        follow_redirects=False,
        limits=POOL_LIMITS,
        headers={"Accept": "application/json", "User-Agent": USER_AGENT},
    )


@dataclass(frozen=True)
class ProbeResult:
    ok: bool
    status: int | None
    latency_ms: float
    detail: str


class JsonHttp:
    def __init__(self, client: httpx.Client) -> None:
        self._client = client

    def probe(self, path: str) -> ProbeResult:
        """GET a path for its status and latency only; any 2xx counts as success."""
        started = time.perf_counter()
        try:
            response = self._client.get(path)
        except httpx.HTTPError as error:
            latency_ms = (time.perf_counter() - started) * 1000
            return ProbeResult(False, None, latency_ms, f"GET {path}: {error}")
        latency_ms = (time.perf_counter() - started) * 1000
        ok = response.is_success
        detail = f"HTTP {response.status_code}" + ("" if ok else f" {_excerpt(response)}")
        return ProbeResult(ok, response.status_code, latency_ms, detail)

    def get(
        self,
        path: str,
        *,
        params: Mapping[str, str] | None = None,
        expected: Collection[int] = (200,),
    ) -> JsonResponse:
        return self._send("GET", path, params=params, body=None, expected=expected)

    def post(
        self,
        path: str,
        body: object,
        *,
        expected: Collection[int] = (200, 201, 202),
    ) -> JsonResponse:
        return self._send("POST", path, params=None, body=body, expected=expected)

    def _send(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, str] | None,
        body: object,
        expected: Collection[int],
    ) -> JsonResponse:
        started = time.perf_counter()
        try:
            response = self._client.request(
                method,
                path,
                params=params,
                json=body,
                headers={"Accept": "application/json"},
            )
        except httpx.HTTPError as error:
            raise UnexpectedResponseError(f"{method} {path}: {error}") from error
        latency_ms = (time.perf_counter() - started) * 1000
        if response.status_code not in expected:
            raise UnexpectedResponseError(
                f"{method} {path}: HTTP {response.status_code} {_excerpt(response)}"
            )
        try:
            parsed: object = response.json()
        except ValueError as error:
            raise UnexpectedResponseError(
                f"{method} {path}: response is not JSON ({response.headers.get('content-type')})"
            ) from error
        return JsonResponse(response.status_code, parsed, latency_ms)


def _excerpt(response: httpx.Response, limit: int = 200) -> str:
    text = response.text.strip().replace("\n", " ")
    return text[:limit]
