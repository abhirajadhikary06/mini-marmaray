"""Restart and crash-recovery tests for CheckpointManager."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from mini_marmaray.common.configuration.configuration import Configuration
from mini_marmaray.common.metadata import CheckpointManager, FileMetadataManager
from mini_marmaray.common.reliability.idempotency import (
    IdempotencyStateError,
    IdempotencyTracker,
)
from mini_marmaray.common.sinks.commitable_sink import ParquetDataFrameSink
from mini_marmaray.utilities.spark_utils import get_spark_session


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    cfg = Configuration(
        {"spark.app.name": "mini-marmaray-checkpoint-restart", "spark.master": "local[1]"}
    )
    session = get_spark_session(cfg)
    yield session
    session.stop()


def _new_checkpoint_manager(meta_path: Path) -> CheckpointManager:
    return CheckpointManager(FileMetadataManager(meta_path))


def test_restart_after_failure_before_commit_resumes_without_data_loss(
    spark,
    tmp_path: Path,
) -> None:
    meta_path = tmp_path / "meta.json"
    out_dir = tmp_path / "orders_parquet"

    # Seed initial committed checkpoint at offset 10
    cp = _new_checkpoint_manager(meta_path)
    cp.save_checkpoint(run_id="run-0", last_offset=10)

    # Run 1: stage data, but fail before sink commit -> checkpoint stays at 10
    sink = ParquetDataFrameSink(out_dir)
    df_batch1 = spark.createDataFrame([(11, "paid"), (12, "paid")], ["id", "status"])
    sink.prepare()
    sink.write(df_batch1)

    with pytest.raises(RuntimeError, match="simulated crash before commit"):
        raise RuntimeError("simulated crash before commit")

    sink.abort()

    # Simulate process restart: new metadata manager + checkpoint manager
    restarted_cp = _new_checkpoint_manager(meta_path)
    assert restarted_cp.get_recovery_offset() == 10
    assert not out_dir.exists()

    # Run 2: replay from offset 10 and commit cleanly
    sink.prepare()
    sink.write(df_batch1)
    commit_res = sink.commit()
    assert commit_res.committed is True

    restarted_cp.save_checkpoint(run_id="run-1", last_offset=12)

    final_cp = _new_checkpoint_manager(meta_path)
    assert final_cp.get_recovery_offset() == 12
    rows = spark.read.parquet(str(out_dir)).collect()
    assert sorted(row["id"] for row in rows) == [11, 12]


def test_restart_after_commit_before_checkpoint_prevents_silent_duplicate(
    spark,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    meta_path = tmp_path / "meta_post_commit.json"
    out_dir = tmp_path / "orders_committed"

    meta_run1 = FileMetadataManager(meta_path)
    cp_run1 = CheckpointManager(meta_run1)
    tracker_run1 = IdempotencyTracker(meta_run1)

    sink = ParquetDataFrameSink(out_dir)
    df_batch = spark.createDataFrame([(1, "paid"), (2, "paid")], ["id", "status"])

    committed_rows: list[tuple[int, str]] = []

    def commit_batch() -> int:
        sink.prepare()
        sink.write(df_batch)
        res = sink.commit()
        assert res.committed is True
        committed_rows.extend([(1, "paid"), (2, "paid")])
        return 2

    # Simulate crash right after sink commit, before checkpoint is saved
    def crash_before_checkpoint(key: str) -> None:
        raise OSError("crash after commit, before checkpoint")

    monkeypatch.setattr(tracker_run1, "mark_processed", crash_before_checkpoint)
    with pytest.raises(OSError, match="crash after commit"):
        tracker_run1.run_once("batch-1", commit_batch)

    # Committed data is still intact on disk
    assert spark.read.parquet(str(out_dir)).count() == 2
    assert cp_run1.load_checkpoint() is None

    # Simulate process restart: fresh managers read persisted metadata
    meta_run2 = FileMetadataManager(meta_path)
    cp_run2 = CheckpointManager(meta_run2)
    tracker_run2 = IdempotencyTracker(meta_run2)

    # Re-running the same batch key must fail loudly instead of blindly duplicating
    with pytest.raises(IdempotencyStateError, match="already in-flight"):
        tracker_run2.run_once("batch-1", commit_batch)

    assert len(committed_rows) == 2
    assert spark.read.parquet(str(out_dir)).count() == 2
    assert cp_run2.load_checkpoint() is None
