"""Retry with exponential backoff for transient failures."""

from __future__ import annotations

import time
from typing import Callable, TypeVar

T = TypeVar("T")


class RetryExhausted(RuntimeError):
    """Raised when all attempts failed. `last_exception` holds the final error."""

    def __init__(self, attempts: int, last_exception: BaseException):
        super().__init__(f"Failed after {attempts} attempt(s): {last_exception}")
        self.attempts = attempts
        self.last_exception = last_exception


def run_with_retry(
    func: Callable[[int], T],
    *,
    max_retries: int,
    delay_seconds: float,
    backoff: float = 2.0,
    retry_on: tuple[type[BaseException], ...] = (Exception,),
    no_retry_on: tuple[type[BaseException], ...] = (),
    sleep: Callable[[float], None] = time.sleep,
    on_retry: Callable[[int, BaseException, float], None] | None = None,
) -> T:
    """Call func(attempt) until it succeeds or max_retries retries are used.

    * attempt starts at 1; the total number of tries is max_retries + 1.
    * Waits delay_seconds, then delay_seconds * backoff, ... between tries.
    * Exceptions in no_retry_on (e.g. bad configuration) fail immediately.

    Each attempt should be idempotent (MERGE / overwrite by partition), so a retry after a
    partial failure cannot duplicate data.
    """
    attempts = max(0, max_retries) + 1
    wait = delay_seconds
    for attempt in range(1, attempts + 1):
        try:
            return func(attempt)
        except no_retry_on:
            raise
        except retry_on as exc:  # noqa: PERF203 - retry loop
            if attempt == attempts:
                raise RetryExhausted(attempt, exc) from exc
            if on_retry:
                on_retry(attempt, exc, wait)
            sleep(wait)
            wait *= backoff
    raise AssertionError("unreachable")  # pragma: no cover
