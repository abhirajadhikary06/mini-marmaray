"""Optional end-to-end integration tests for the distributed pipeline."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from mini_marmaray.common.distributed import (
    DLQPolicy,
    LocalAtomicFileStateStore,
    PartitionCheckpointManager,
    QuarantineRouter,
    StateVersionConflictError,
    TransformPipeline,
)

pytestmark = pytest.mark.integration


def _integration_enabled() -> bool:
    return os.environ.get("RUN_DISTRIBUTED_INTEGRATION", "").strip().lower() in {
        "1",
        "true",
        "yes",
    }


@dataclass
class _Record:
    record_id: int | None
    amount: int | None
    partition: str
    offset: int


class _InMemoryBatchSource:
    def __init__(self, batches: list[list[_Record]]) -> None:
        self._batches = batches
        self._cursor = 0

    def read_next(self) -> list[_Record] | None:
        if self._cursor >= len(self._batches):
            return None
        batch = self._batches[self._cursor]
        self._cursor += 1
        return batch


class _FlakySink:
    def __init__(self, fail_times: int = 0) -> None:
        self._remaining_failures = fail_times
        self.records: list[_Record] = []

    def write_records(self, records: list[_Record]) -> None:
        if self._remaining_failures > 0:
            self._remaining_failures -= 1
            raise RuntimeError("simulated transient sink write failure")
        self.records.extend(records)


class _NormalizeAmountTransform:
    def transform(self, records: list[_Record]) -> list[_Record]:
        return [
            _Record(
                record_id=r.record_id,
                amount=(r.amount * 2 if r.amount is not None else None),
                partition=r.partition,
                offset=r.offset,
            )
            for r in records
        ]


def _run_micro_batch(
    records: list[_Record],
    *,
    transform_pipeline: TransformPipeline,
    policy: DLQPolicy,
    primary_sink: _FlakySink,
    dlq_sink: _FlakySink,
    checkpoint_mgr: PartitionCheckpointManager,
    job_id: str,
) -> tuple[int, int]:
    transformed: list[_Record] = transform_pipeline.transform(records)  # type: ignore[assignment]
    valid: list[_Record] = []
    quarantined: list[dict[str, Any]] = []

    for rec in transformed:
        is_valid = rec.record_id is not None and rec.amount is not None and rec.amount >= 0
        if is_valid:
            valid.append(rec)
        else:
            quarantined.append({"record": rec, "reason": policy.error_reason})

    # Write the primary branch first so its failure cannot duplicate DLQ records on retry.
    primary_sink.write_records(valid)
    dlq_sink.write_records([item["record"] for item in quarantined])

    checkpoint = checkpoint_mgr.load(job_id)
    latest_version = checkpoint.version
    for rec in valid:
        checkpoint = checkpoint_mgr.commit_partition(
            job_id=job_id,
            partition=rec.partition,
            offset=rec.offset,
            expected_version=checkpoint.version,
        )
    return len(valid), checkpoint.version - latest_version


@pytest.mark.skipif(
    not _integration_enabled(),
    reason="Set RUN_DISTRIBUTED_INTEGRATION=1 to run distributed integration tests",
)
def test_distributed_pipeline_restart_after_failed_write(tmp_path: Path) -> None:
    job_id = "orders_integration"
    store = LocalAtomicFileStateStore(tmp_path / "state")
    checkpoint_mgr = PartitionCheckpointManager(store)
    policy = DLQPolicy(
        valid_condition="record_id IS NOT NULL AND amount >= 0",
        error_reason="invalid_or_null_record",
    )
    _ = QuarantineRouter(policy)  # Confirms policy/router wiring remains compatible.
    pipeline = TransformPipeline([_NormalizeAmountTransform()])  # type: ignore[list-item]

    source = _InMemoryBatchSource(
        batches=[
            [
                _Record(1, 10, "orders:0", 101),
                _Record(2, -5, "orders:0", 102),
                _Record(None, 20, "orders:0", 103),
            ],
            [
                _Record(3, 15, "orders:1", 201),
            ],
        ]
    )
    primary_sink = _FlakySink(fail_times=1)
    dlq_sink = _FlakySink()

    # Batch 1 fails during primary write; checkpoint must remain at version 0.
    batch_1 = source.read_next()
    assert batch_1 is not None
    with pytest.raises(RuntimeError, match="transient sink write failure"):
        _run_micro_batch(
            batch_1,
            transform_pipeline=pipeline,
            policy=policy,
            primary_sink=primary_sink,
            dlq_sink=dlq_sink,
            checkpoint_mgr=checkpoint_mgr,
            job_id=job_id,
        )

    restarted_mgr = PartitionCheckpointManager(LocalAtomicFileStateStore(tmp_path / "state"))
    assert restarted_mgr.load(job_id).version == 0
    assert restarted_mgr.load(job_id).offsets == {}
    assert primary_sink.records == []
    assert dlq_sink.records == []

    # Restart and retry batch 1, then process batch 2.
    valid_1, _ = _run_micro_batch(
        batch_1,
        transform_pipeline=pipeline,
        policy=policy,
        primary_sink=primary_sink,
        dlq_sink=dlq_sink,
        checkpoint_mgr=restarted_mgr,
        job_id=job_id,
    )
    assert valid_1 == 1
    assert len(dlq_sink.records) == 2

    batch_2 = source.read_next()
    assert batch_2 is not None
    valid_2, _ = _run_micro_batch(
        batch_2,
        transform_pipeline=pipeline,
        policy=policy,
        primary_sink=primary_sink,
        dlq_sink=dlq_sink,
        checkpoint_mgr=restarted_mgr,
        job_id=job_id,
    )
    assert valid_2 == 1

    final_cp = restarted_mgr.load(job_id)
    assert final_cp.version == 2
    assert final_cp.offsets == {"orders:0": 101, "orders:1": 201}
    assert [(r.record_id, r.amount) for r in primary_sink.records] == [(1, 20), (3, 30)]


def test_stale_cas_conflict_detected_on_concurrent_commit(tmp_path: Path) -> None:
    if not _integration_enabled():
        pytest.skip("Set RUN_DISTRIBUTED_INTEGRATION=1 to run distributed integration tests")

    mgr = PartitionCheckpointManager(LocalAtomicFileStateStore(tmp_path / "state"))
    mgr.commit_partition("orders_conflict", "orders:0", 10, expected_version=0)

    with pytest.raises(StateVersionConflictError):
        mgr.commit_partition("orders_conflict", "orders:0", 20, expected_version=0)
