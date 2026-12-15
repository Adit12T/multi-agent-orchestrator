# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""Retries for transient errors, a circuit breaker per worker, and a repetition guard."""
from __future__ import annotations

import asyncio
import hashlib
import random
import time
from collections import Counter
from collections.abc import Awaitable, Callable
from typing import TypeVar

import httpx

T = TypeVar("T")

# The same classes llm-gateway-otel falls back on: another try can succeed.
RETRYABLE_STATUS = {408, 409, 425, 429, 500, 502, 503, 504}


class WorkerError(Exception):
    def __init__(self, message: str, retryable: bool = False):
        super().__init__(message)
        self.retryable = retryable


class CircuitOpen(WorkerError):
    def __init__(self, name: str):
        super().__init__(f"circuit open for worker '{name}'", retryable=False)


def is_retryable(exc: BaseException) -> bool:
    if isinstance(exc, WorkerError):
        return exc.retryable
    if isinstance(exc, (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError, asyncio.TimeoutError)):
        return True
    if isinstance(exc, httpx.HTTPStatusError):
        return exc.response.status_code in RETRYABLE_STATUS
    return False


async def retry(fn: Callable[[], Awaitable[T]], attempts: int, base_delay: float = 0.5,
                max_delay: float = 8.0, on_retry: Callable[[int, BaseException], None] | None = None) -> T:
    """Call fn; on a retryable error wait with full-jitter exponential backoff and call again."""
    for n in range(attempts + 1):
        try:
            return await fn()
        except Exception as exc:  # noqa: BLE001 - classified below
            if n >= attempts or not is_retryable(exc):
                raise
            if on_retry:
                on_retry(n + 1, exc)
            await asyncio.sleep(random.uniform(0, min(max_delay, base_delay * 2 ** n)))
    raise AssertionError("unreachable")


class CircuitBreaker:
    """Opens after N failures in a row; after reset_s one trial call is let through (half-open)."""

    def __init__(self, name: str, failures: int, reset_s: float):
        self.name, self.threshold, self.reset_s = name, failures, reset_s
        self.failures = 0
        self.opened_at: float | None = None

    @property
    def state(self) -> str:
        if self.opened_at is None:
            return "closed"
        return "half_open" if time.monotonic() - self.opened_at >= self.reset_s else "open"

    def before(self) -> None:
        if self.state == "open":
            raise CircuitOpen(self.name)

    def success(self) -> None:
        self.failures, self.opened_at = 0, None

    def failure(self) -> None:
        self.failures += 1
        if self.failures >= self.threshold or self.state == "half_open":
            self.opened_at = time.monotonic()


class RepetitionGuard:
    """MAST's most frequent failure is step repetition: stop the same worker getting the same brief again."""

    def __init__(self, max_repeats: int):
        self.max_repeats = max_repeats
        self.seen: Counter[str] = Counter()

    @staticmethod
    def key(worker: str, brief: str) -> str:
        return hashlib.sha256(f"{worker}\x00{' '.join(brief.split()).lower()}".encode()).hexdigest()

    def allow(self, worker: str, brief: str) -> bool:
        k = self.key(worker, brief)
        self.seen[k] += 1
        return self.seen[k] <= self.max_repeats
