"""Unit tests for FailureHandler and end-to-end Phase 4 reliability flows."""

from pathlib import Path

from mini_marmaray.common.metadata import CheckpointManager, FileMetadataManager
from mini_marmaray.common.reliability import (
    FailureHandler,
    IdempotencyTracker,
    RetryPolicy,
    run_with_retry,
)


def test_failure_handler_runs_cleanup_and_persists_record(tmp_path: Path) -> None:
    meta_path = tmp_path / "meta.json"
    meta = FileMetadataManager(meta_path)
    handler = FailureHandler(meta)
    cleaned_up = False

    def abort_sink() -> None:
        nonlocal cleaned_up
        cleaned_up = True

    record = handler.handle_failure(
        stage="sink_commit",
        run_id="run-002",
        error=RuntimeError("disk full"),
        cleanup=abort_sink,
        metadata={"offset": 120},
    )

    assert cleaned_up is True
    assert record.stage == "sink_commit"
    assert record.error_type == "RuntimeError"

    reloaded = FileMetadataManager(meta_path).load_metadata()
    assert reloaded["last_failure"]["run_id"] == "run-002"
    assert reloaded["last_failure"]["message"] == "disk full"
    assert reloaded["last_failure"]["metadata"] == {"offset": 120}


def test_reliability_flow_retry_idempotency_and_checkpoint(tmp_path: Path) -> None:
    meta_path = tmp_path / "pipeline_meta.json"
    meta = FileMetadataManager(meta_path)
    checkpoints = CheckpointManager(meta)
    tracker = IdempotencyTracker(meta)
    attempts = 0

    def process_batch() -> int:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise TimeoutError("transient timeout")
        return 100

    policy = RetryPolicy(
        max_attempts=2,
        initial_delay_seconds=0.0,
        retryable_exceptions=(TimeoutError,),
    )

    executed, new_offset = tracker.run_once(
        "batch-100",
        lambda: run_with_retry(process_batch, policy),
    )
    assert executed is True
    assert new_offset == 100
    checkpoints.save_checkpoint(run_id="run-100", last_offset=new_offset)

    # Re-running the same batch key is skipped and recovery offset stays 100.
    executed_again, _ = tracker.run_once("batch-100", lambda: 999)
    assert executed_again is False
    assert checkpoints.get_recovery_offset() == 100

def test_failure_handler_persists_original_and_cleanup_error(tmp_path: Path) -> None:
    meta_path = tmp_path / "meta_cleanup_fail.json"
    meta = FileMetadataManager(meta_path)
    handler = FailureHandler(meta)

    def failing_cleanup() -> None:
        raise OSError("failed to remove staging dir")

    record = handler.handle_failure(
        stage="sink_commit",
        run_id="run-003",
        error=RuntimeError("disk full"),
        cleanup=failing_cleanup,
        metadata={"offset": 250},
    )

    assert record.error_type == "RuntimeError"
    assert record.message == "disk full"
    assert record.metadata["offset"] == 250
    assert record.metadata["cleanup_error"] == {
        "error_type": "OSError",
        "message": "failed to remove staging dir",
    }

    reloaded = FileMetadataManager(meta_path).load_metadata()
    saved = reloaded["last_failure"]
    assert saved["run_id"] == "run-003"
    assert saved["error_type"] == "RuntimeError"
    assert saved["message"] == "disk full"
    assert saved["metadata"]["offset"] == 250
    assert saved["metadata"]["cleanup_error"] == {
        "error_type": "OSError",
        "message": "failed to remove staging dir",
    }
    