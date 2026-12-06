"""Retry only transient failures. Authorization and bad requests stop immediately."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from meridian.errors import Retryable, RetriesExhausted


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 3
    base_seconds: float = 0.2
    max_seconds: float = 5.0

    def delay(self, failed_attempts: int, jitter: Callable[[], float]) -> float:
        growth = min(self.max_seconds, self.base_seconds * (2 ** (failed_attempts - 1)))
        return growth * jitter()


def call_with_retry(fn: Callable[[], object], policy: RetryPolicy, *, sleep, jitter):
    attempt = 0
    while True:
        attempt += 1
        try:
            return fn(), attempt
        except Retryable as exc:
            if attempt >= policy.max_attempts:
                raise RetriesExhausted(exc, attempt) from exc
            sleep(policy.delay(attempt, jitter))
