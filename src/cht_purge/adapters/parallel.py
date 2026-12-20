from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

MAX_PARALLEL_PROBES = 16


def probe_pool(requests: int) -> ThreadPoolExecutor:
    """Threads for ``requests`` read-only requests sent at once, within a fixed bound."""
    return ThreadPoolExecutor(max_workers=max(1, min(requests, MAX_PARALLEL_PROBES)))
