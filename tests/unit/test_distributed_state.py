"""Unit tests for durable, partition-level atomic checkpoint and metadata storage."""

from __future__ import annotations

import multiprocessing as mp
from pathlib import Path
from typing import Any

import pytest

from mini_marmaray.common.distributed import (
    DistributedMetadataManager,
    InMemoryAtomicStateStore,
    LocalAtomicFileStateStore,
    PartitionCheckpointManager,
    StateVersionConflictError,
)


def _worker_commit(base_dir: str, job_id: str, partition: str, offset: int) -> str:
    store = LocalAtomicFileStateStore(base_dir)
    mgr = PartitionCheckpointManager(store)
    try:
        mgr.commit_partition(job_id, partition, offset, expected_version=0)
        return "ok"
    except StateVersionConflictError:
        return "conflict"


def test_partition_checkpoint_commit_and_conflict_detection() -> None:
    store = InMemoryAtomicStateStore()
    mgr = PartitionCheckpointManager(store)

    initial = mgr.load("kafka_events")
    assert initial.offsets == {}
    assert initial.version == 0

    cp1 = mgr.commit_partition("kafka_events", "events:0", 120, expected_version=0)
    assert cp1.offsets == {"events:0": 120}
    assert cp1.version == 1

    cp2 = mgr.commit_partition("kafka_events", "events:1", 45, expected_version=1)
    assert cp2.offsets == {"events:0": 120, "events:1": 45}
    assert cp2.version == 2

    with pytest.raises(StateVersionConflictError, match="expected 1, found 2"):
        mgr.commit_partition("kafka_events", "events:0", 999, expected_version=1)


def test_local_atomic_file_state_store_persists_across_instances(tmp_path: Path) -> None:
    store1 = LocalAtomicFileStateStore(tmp_path)
    meta1 = DistributedMetadataManager(store1)
    saved = meta1.put("orders_table", {"schema_version": 2, "last_instant": "20261224"}, 0)
    assert saved.version == 1

    store2 = LocalAtomicFileStateStore(tmp_path)
    meta2 = DistributedMetadataManager(store2)
    reloaded = meta2.get("orders_table")
    assert reloaded.version == 1
    assert reloaded.payload == {"schema_version": 2, "last_instant": "20261224"}

    with pytest.raises(StateVersionConflictError):
        meta2.put("orders_table", {"schema_version": 3}, expected_version=0)


def test_concurrent_processes_prevent_overwrite_and_detect_conflict(tmp_path: Path) -> None:
    ctx = mp.get_context("spawn")
    with ctx.Pool(processes=2) as pool:
        results = pool.starmap(
            _worker_commit,
            [
                (str(tmp_path), "orders_stream", "p0", 100),
                (str(tmp_path), "orders_stream", "p0", 200),
            ],
        )

    assert sorted(results) == ["conflict", "ok"]

    mgr = PartitionCheckpointManager(LocalAtomicFileStateStore(tmp_path))
    loaded = mgr.load("orders_stream")
    assert loaded.version == 1
    assert loaded.offsets["p0"] in (100, 200)
    assert list(tmp_path.glob("*.tmp")) == []


def test_interrupted_save_leaves_committed_state_and_cleans_tmp(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = LocalAtomicFileStateStore(tmp_path)
    mgr = PartitionCheckpointManager(store)
    mgr.commit_partition("orders_stream", "p0", 10, expected_version=0)

    def boom(_obj: Any) -> str:
        raise OSError("simulated crash mid-serialization")

    monkeypatch.setattr("json.dumps", boom)
    with pytest.raises(OSError, match="simulated crash mid-serialization"):
        mgr.commit_partition("orders_stream", "p0", 999, expected_version=1)

    monkeypatch.undo()
    reloaded = mgr.load("orders_stream")
    assert reloaded.version == 1
    assert reloaded.offsets == {"p0": 10}
    assert list(tmp_path.glob("*.tmp")) == []


def test_state_validation_errors() -> None:
    mgr = PartitionCheckpointManager(InMemoryAtomicStateStore())
    with pytest.raises(ValueError, match="job_id must be non-empty"):
        mgr.load("   ")
    with pytest.raises(ValueError, match="partition must be non-empty"):
        mgr.commit_partition("job1", "", 10, expected_version=0)
    with pytest.raises(ValueError, match="namespace must be non-empty"):
        DistributedMetadataManager(InMemoryAtomicStateStore()).get(" ")
        