"""Unit tests for the high-level Python SDK."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from mini_marmaray.common.distributed.dlq import QuarantineRouter
from mini_marmaray.sdk import DistributedPipeline


@dataclass
class FakeQuarantineResult:
    valid: FakeDataFrame
    quarantined: FakeDataFrame


@dataclass
class FakeDataFrame:
    rows: list[dict[str, Any]]
    columns: list[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        if not self.columns and self.rows:
            self.columns = list(self.rows[0].keys())

    def select(self, *cols: str) -> FakeDataFrame:
        return FakeDataFrame(
            rows=[{c: r.get(c) for c in cols} for r in self.rows],
            columns=list(cols),
        )

    def withColumnRenamed(self, existing: str, new: str) -> FakeDataFrame:
        new_rows = [{(new if k == existing else k): v for k, v in r.items()} for r in self.rows]
        new_cols = [new if c == existing else c for c in self.columns]
        return FakeDataFrame(rows=new_rows, columns=new_cols)

    def filter(self, condition: str) -> FakeDataFrame:
        if condition == "amount > 0":
            return FakeDataFrame(
                rows=[r for r in self.rows if (r.get("amount") or 0) > 0],
                columns=list(self.columns),
            )
        if condition == "NOT (amount > 0)":
            return FakeDataFrame(
                rows=[r for r in self.rows if (r.get("amount") or 0) <= 0],
                columns=list(self.columns),
            )
        return FakeDataFrame(rows=list(self.rows), columns=list(self.columns))

    def count(self) -> int:
        return len(self.rows)


def test_sdk_pipeline_validation() -> None:
    with pytest.raises(ValueError, match="job_id must be non-empty"):
        DistributedPipeline("   ")


def test_sdk_pipeline_runs_transforms_dlq_and_checkpoint(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def split_fake_dataframe(
        _router: QuarantineRouter,
        dataframe: FakeDataFrame,
    ) -> FakeQuarantineResult:
        return FakeQuarantineResult(
            valid=dataframe.filter("amount > 0"),
            quarantined=dataframe.filter("NOT (amount > 0)"),
        )

    monkeypatch.setattr(QuarantineRouter, "split", split_fake_dataframe)
    df = FakeDataFrame(
        rows=[
            {"id": 1, "raw_name": "alice", "amount": 100},
            {"id": 2, "raw_name": "bob", "amount": -5},
        ]
    )

    result = (
        DistributedPipeline("orders_sdk_test")
        .rename({"raw_name": "name"})
        .select(["id", "name", "amount"])
        .with_dlq("amount > 0", error_reason="negative_amount")
        .with_checkpoints(tmp_path / "cp")
        .run_dataframe(df, partition="orders:0", offset=42)  # type: ignore[arg-type]
    )

    assert result.status == "succeeded"
    assert result.rows_read == 2
    assert result.rows_valid == 1
    assert result.rows_quarantined == 1
    assert result.checkpoint_version == 1
    assert result.checkpoint_offsets == {"orders:0": 42}
    assert "orders_sdk_test" in result.prometheus_metrics
