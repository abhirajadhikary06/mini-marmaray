"""Unit tests for retry handling and idempotency tracking."""

from pathlib import Path

import pytest

from mini_marmaray.common.metadata import FileMetadataManager
from mini_marmaray.common.reliability import IdempotencyTracker, RetryPolicy, run_with_retry
from mini_marmaray.common.reliability.idempotency import (
    PROCESSED_KEYS_FIELD,
    IdempotencyStateError,
)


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


def test_idempotency_tracker_fails_on_malformed_saved_keys(tmp_path: Path) -> None:
    meta = FileMetadataManager(tmp_path / "meta_bad.json")
    meta.set(PROCESSED_KEYS_FIELD, "not-a-list")
    meta.save_metadata()

    tracker = IdempotencyTracker(meta)
    with pytest.raises(IdempotencyStateError, match="Malformed metadata field"):
        tracker.run_once("batch-1", lambda: 1)


def test_idempotency_tracker_fails_on_non_string_key_entries(tmp_path: Path) -> None:
    meta = FileMetadataManager(tmp_path / "meta_non_str.json")
    meta.set(PROCESSED_KEYS_FIELD, ["ok", 123])
    meta.save_metadata()

    tracker = IdempotencyTracker(meta)
    with pytest.raises(IdempotencyStateError, match="Malformed metadata field"):
        tracker.has_processed("ok")


def test_idempotency_tracker_blocks_duplicate_after_post_write_commit_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    meta = FileMetadataManager(tmp_path / "meta_crash.json")
    tracker = IdempotencyTracker(meta)
    calls = 0

    def work() -> str:
        nonlocal calls
        calls += 1
        return "written"

    original_mark = tracker.mark_processed

    def crash_on_commit(key: str) -> None:
        raise OSError("Simulated crash after write")

    monkeypatch.setattr(tracker, "mark_processed", crash_on_commit)
    with pytest.raises(OSError, match="Simulated crash after write"):
        tracker.run_once("batch-crash", work)

    assert calls == 1
    assert tracker.is_in_flight("batch-crash") is True

    # On restart, retrying must fail clearly instead of duplicating the write
    monkeypatch.setattr(tracker, "mark_processed", original_mark)
    with pytest.raises(IdempotencyStateError, match="already in-flight"):
        tracker.run_once("batch-crash", work)
    assert calls == 1


def test_idempotency_tracker_clears_in_flight_on_operation_failure(tmp_path: Path) -> None:
    meta = FileMetadataManager(tmp_path / "meta_retry.json")
    tracker = IdempotencyTracker(meta)

    with pytest.raises(ValueError, match="transient"):
        tracker.run_once("batch-retry", lambda: (_ for _ in ()).throw(ValueError("transient")))

    assert tracker.is_in_flight("batch-retry") is False
    ran, result = tracker.run_once("batch-retry", lambda: "ok")
    assert ran is True
    assert result == "ok"
    assert tracker.has_processed("batch-retry") is True
