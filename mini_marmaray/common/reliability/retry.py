"""Retry handling with exponential backoff for transient pipeline failures."""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass


@dataclass(frozen=True)
class RetryPolicy:
    """Configuration for retrying transient exceptions."""

    max_attempts: int = 3
    initial_delay_seconds: float = 0.5
    backoff_multiplier: float = 2.0
    retryable_exceptions: tuple[type[BaseException], ...] = (Exception,)

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if self.initial_delay_seconds < 0:
            raise ValueError("initial_delay_seconds must be non-negative")
        if self.backoff_multiplier < 1:
            raise ValueError("backoff_multiplier must be at least 1")


def run_with_retry[T](
    operation: Callable[[], T],
    policy: RetryPolicy,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> T:
    """Execute ``operation`` and retry on retryable exceptions with backoff."""
    delay = policy.initial_delay_seconds
    last_error: BaseException | None = None

    for attempt in range(1, policy.max_attempts + 1):
        try:
            return operation()
        except policy.retryable_exceptions as exc:
            last_error = exc
            if attempt == policy.max_attempts:
                break
            sleep_fn(delay)
            delay *= policy.backoff_multiplier

    assert last_error is not None
    raise last_error
