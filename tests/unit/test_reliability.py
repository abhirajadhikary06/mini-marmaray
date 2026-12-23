"""Unit tests for retry handling and idempotency tracking."""

from pathlib import Path

import pytest

from mini_marmaray.common.metadata import FileMetadataManager
from mini_marmaray.common.reliability import IdempotencyTracker, RetryPolicy, run_with_retry


def test_run_with_retry_succeeds_after_transient_failures() -> None:
    attempts = 0
    delays: list[float] = []

    def flaky_op() -> str:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise ConnectionError("temporary blip")
        return "ok"

    policy = RetryPolicy(
        max_attempts=3,
        initial_delay_seconds=0.1,
        backoff_multiplier=2.0,
        retryable_exceptions=(ConnectionError,),
    )
    result = run_with_retry(flaky_op, policy, sleep_fn=delays.append)

    assert result == "ok"
    assert attempts == 3
    assert delays == [0.1, 0.2]


def test_run_with_retry_raises_after_exhausting_attempts() -> None:
    policy = RetryPolicy(max_attempts=2, initial_delay_seconds=0.0)
    with pytest.raises(RuntimeError, match="boom"):
        run_with_retry(lambda: (_ for _ in ()).throw(RuntimeError("boom")), policy)


def test_idempotency_tracker_skips_duplicate_key(tmp_path: Path) -> None:
    meta = FileMetadataManager(tmp_path / "meta.json")
    tracker = IdempotencyTracker(meta)
    calls = 0

    def work() -> int:
        nonlocal calls
        calls += 1
        return 42

    ran_first, result_first = tracker.run_once("batch-2026-12-23", work)
    ran_second, result_second = tracker.run_once("batch-2026-12-23", work)

    assert ran_first is True
    assert result_first == 42
    assert ran_second is False
    assert result_second is None
    assert calls == 1
