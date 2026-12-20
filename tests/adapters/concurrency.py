"""A mocked server that answers after a delay and remembers how many requests overlapped."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable

import httpx


class Overlap:
    def __init__(self, answer: Callable[[httpx.Request], httpx.Response], delay: float = 0.05):
        self._answer = answer
        self._delay = delay
        self._lock = threading.Lock()
        self._in_flight = 0
        self.peak = 0

    def handle(self, request: httpx.Request) -> httpx.Response:
        with self._lock:
            self._in_flight += 1
            self.peak = max(self.peak, self._in_flight)
        time.sleep(self._delay)
        with self._lock:
            self._in_flight -= 1
        return self._answer(request)
