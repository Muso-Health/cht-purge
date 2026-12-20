from __future__ import annotations

import threading
from collections.abc import Callable

from cht_purge.domain.retry import Retry


class RetryRecorder:
    """Collects the retries adapters make, from any thread, until they are drained."""

    def __init__(self, on_retry: Callable[[Retry], None] | None = None) -> None:
        self._on_retry = on_retry
        self._lock = threading.Lock()
        self._retries: list[Retry] = []

    def record(self, retry: Retry) -> None:
        with self._lock:
            self._retries.append(retry)
        if self._on_retry is not None:
            self._on_retry(retry)

    def drain(self) -> tuple[Retry, ...]:
        with self._lock:
            drained = tuple(self._retries)
            self._retries.clear()
        return drained
