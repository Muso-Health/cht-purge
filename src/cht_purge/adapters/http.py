"""A thin JSON-over-HTTP wrapper that turns every deviation into UnexpectedResponseError."""

from __future__ import annotations

import time
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from datetime import datetime
from email.utils import parsedate_to_datetime

import httpx

from cht_purge import __version__
from cht_purge.application.ports import UnavailableError, UnexpectedResponseError
from cht_purge.domain.pace import MAX_FETCH_CONCURRENCY
from cht_purge.domain.retry import NO_RETRY, Retry, RetryPolicy

from .retries import RetryRecorder

USER_AGENT = f"cht-purge/{__version__}"

TRANSIENT_STATUSES = frozenset({500, 502, 503, 504})


@dataclass(frozen=True)
class JsonResponse:
    status: int
    body: object
    latency_ms: float
    server_time: datetime | None = None
    """The server's clock when it answered, from the Date header, if readable."""


def _server_time(response: httpx.Response) -> datetime | None:
    try:
        moment = parsedate_to_datetime(response.headers.get("date", ""))
    except (TypeError, ValueError):
        return None
    return moment if moment.tzinfo is not None else None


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


class _TransientError(Exception):
    def __init__(self, reason: str, response: httpx.Response | None, latency_ms: float) -> None:
        super().__init__(reason)
        self.reason = reason
        self.response = response
        self.latency_ms = latency_ms


class JsonHttp:
    """Read-only requests are retried after a transient failure (connection error, timeout,
    HTTP 500, 502, 503 or 504) as ``retry`` allows; a request that writes is sent once."""

    def __init__(
        self,
        client: httpx.Client,
        *,
        retry: RetryPolicy = NO_RETRY,
        retries: RetryRecorder | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._client = client
        self._retry = retry
        self._retries = retries
        self._sleep = sleep

    def probe(self, path: str) -> ProbeResult:
        """GET a path for its status and latency only; any 2xx counts as success."""
        try:
            response, latency_ms = self._exchange("GET", path, None, None, (), read_only=True)
        except _TransientError as failure:
            status = failure.response.status_code if failure.response is not None else None
            return ProbeResult(False, status, failure.latency_ms, f"GET {path}: {failure.reason}")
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
        return self._send("GET", path, params=params, body=None, expected=expected, read_only=True)

    def post(
        self,
        path: str,
        body: object,
        *,
        expected: Collection[int] = (200, 201, 202),
        read_only: bool = False,
    ) -> JsonResponse:
        """``read_only`` marks a POST that changes nothing, such as a bulk read."""
        return self._send(
            "POST", path, params=None, body=body, expected=expected, read_only=read_only
        )

    def _send(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, str] | None,
        body: object,
        expected: Collection[int],
        read_only: bool,
    ) -> JsonResponse:
        try:
            response, latency_ms = self._exchange(
                method, path, params, body, expected, read_only=read_only
            )
        except _TransientError as failure:
            raise UnavailableError(f"{method} {path}: {failure.reason}") from failure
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
        return JsonResponse(response.status_code, parsed, latency_ms, _server_time(response))

    def _exchange(
        self,
        method: str,
        path: str,
        params: Mapping[str, str] | None,
        body: object,
        expected: Collection[int],
        *,
        read_only: bool,
    ) -> tuple[httpx.Response, float]:
        """The response and the latency of the attempt that gave it; raises ``_TransientError`` when
        the last attempt allowed failed transiently."""
        attempt, waited = 1, 0.0
        while True:
            try:
                return self._attempt(method, path, params, body, expected)
            except _TransientError as failure:
                wait = self._retry.delay_before(attempt + 1, waited) if read_only else None
                if wait is None:
                    if attempt > 1:
                        failure.reason += f" ({attempt} attempts)"
                    raise
                if self._retries is not None:
                    self._retries.record(Retry(f"{method} {path}", attempt, failure.reason, wait))
                self._sleep(wait)
                waited += wait
                attempt += 1

    def _attempt(
        self,
        method: str,
        path: str,
        params: Mapping[str, str] | None,
        body: object,
        expected: Collection[int],
    ) -> tuple[httpx.Response, float]:
        started = time.perf_counter()
        try:
            response = self._client.request(
                method,
                path,
                params=params,
                json=body,
                headers={"Accept": "application/json"},
            )
        except httpx.TransportError as error:
            latency_ms = (time.perf_counter() - started) * 1000
            raise _TransientError(str(error) or type(error).__name__, None, latency_ms) from error
        except httpx.HTTPError as error:
            raise UnexpectedResponseError(f"{method} {path}: {error}") from error
        latency_ms = (time.perf_counter() - started) * 1000
        if response.status_code in TRANSIENT_STATUSES and response.status_code not in expected:
            reason = f"HTTP {response.status_code} {_excerpt(response)}".rstrip()
            raise _TransientError(reason, response, latency_ms)
        return response, latency_ms


def _excerpt(response: httpx.Response, limit: int = 200) -> str:
    text = response.text.strip().replace("\n", " ")
    return text[:limit]
