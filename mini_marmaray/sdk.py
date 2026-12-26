"""High-level Python SDK for mini-marmaray pipelines."""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from mini_marmaray.common.distributed import (
    DistributedLakehouseSink,
    DistributedMetricsRecorder,
    DLQPolicy,
    FilterExprTransform,
    LocalAtomicFileStateStore,
    NativeColumnTransform,
    PartitionCheckpointManager,
    PartitionMetrics,
    QuarantineRouter,
    RenameColumnsTransform,
    SelectColumnsTransform,
    TransformPipeline,
    make_lakehouse_config,
)
from mini_marmaray.common.distributed.contract import IDistributedTransform

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame

EngineType = Literal["local", "spark"]
RunStatus = Literal["succeeded", "failed"]


@dataclass(frozen=True)
class PipelineResult:
    """Structured outcome returned by every SDK pipeline run."""

    job_id: str
    engine: EngineType
    status: RunStatus
    rows_read: int
    rows_valid: int
    rows_quarantined: int
    duration_seconds: float
    checkpoint_version: int | None = None
    checkpoint_offsets: dict[str, int | str] = field(default_factory=dict)
    prometheus_metrics: str = ""
    error: str | None = None


class DistributedPipeline:
    """Fluent SDK wrapper for mini-marmaray's distributed data plane.

    Composes transforms, DLQ quarantine routing, optional lakehouse sink
    writes, atomic CAS checkpoints, and Prometheus/OTel metrics behind a
    single builder API.
    """

    def __init__(
        self,
        job_id: str,
        *,
        checkpoint_dir: str | Path | None = None,
        dlq_policy: DLQPolicy | None = None,
        lakehouse_sink: DistributedLakehouseSink | None = None,
        metrics_recorder: DistributedMetricsRecorder | None = None,
    ) -> None:
        if not job_id.strip():
            raise ValueError("job_id must be non-empty")
        self.job_id = job_id
        self._transforms: list[IDistributedTransform] = []
        self._dlq_policy = dlq_policy
        self._lakehouse_sink = lakehouse_sink
        self._checkpoint_dir = Path(checkpoint_dir) if checkpoint_dir is not None else None
        self._recorder = metrics_recorder or DistributedMetricsRecorder(job_id=job_id)

    def select(self, columns: Sequence[str]) -> DistributedPipeline:
        """Select a subset of columns lazily."""
        self._transforms.append(SelectColumnsTransform(columns))
        return self

    def rename(self, mapping: dict[str, str]) -> DistributedPipeline:
        """Rename columns using ``{old_name: new_name}``."""
        self._transforms.append(RenameColumnsTransform(mapping))
        return self

    def filter(self, condition: str) -> DistributedPipeline:
        """Filter rows with a Spark SQL expression."""
        self._transforms.append(FilterExprTransform(condition))
        return self

    def with_column(
        self,
        column_name: str,
        expr_builder: Callable[[], Column],
    ) -> DistributedPipeline:
        """Add or replace a column using a native PySpark expression builder."""
        self._transforms.append(NativeColumnTransform(column_name, expr_builder))
        return self

    def add_transform(self, transform: IDistributedTransform) -> DistributedPipeline:
        """Append any custom ``IDistributedTransform`` step."""
        self._transforms.append(transform)
        return self

    def with_dlq(
        self,
        valid_condition: str,
        *,
        error_reason: str = "validation_failed",
    ) -> DistributedPipeline:
        """Configure quarantine routing for invalid rows."""
        self._dlq_policy = DLQPolicy(
            valid_condition=valid_condition,
            error_reason=error_reason,
        )
        return self

    def with_lakehouse_sink(
        self,
        table_path: str,
        *,
        table_format: Literal["delta", "iceberg", "hudi"] = "delta",
        write_mode: Literal["append", "overwrite", "merge"] = "append",
        primary_key_columns: tuple[str, ...] = (),
        partition_by: tuple[str, ...] = (),
    ) -> DistributedPipeline:
        """Configure a Delta, Iceberg, or Hudi lakehouse sink."""
        cfg = make_lakehouse_config(
            table_path=table_path,
            table_format=table_format,
            write_mode=write_mode,
            primary_key_columns=primary_key_columns,
            partition_by=partition_by,
        )
        self._lakehouse_sink = DistributedLakehouseSink(cfg)
        return self

    def with_checkpoints(self, checkpoint_dir: str | Path) -> DistributedPipeline:
        """Enable atomic local file CAS checkpoints."""
        self._checkpoint_dir = Path(checkpoint_dir)
        return self

    def _build_checkpoint_manager(self) -> PartitionCheckpointManager | None:
        if self._checkpoint_dir is None:
            return None
        return PartitionCheckpointManager(LocalAtomicFileStateStore(self._checkpoint_dir))

    def run_dataframe(
        self,
        dataframe: DataFrame,
        *,
        partition: str | None = None,
        offset: int | None = None,
        dry_run: bool = False,
    ) -> PipelineResult:
        """Execute transforms, optional DLQ split, sink write, and checkpointing."""
        start = time.perf_counter()
        rows_read = 0
        rows_valid = 0
        rows_quarantined = 0
        cp_version: int | None = None
        cp_offsets: dict[str, int | str] = {}

        try:
            with self._recorder.stage_timer("sdk_pipeline") as stage:
                pipeline = TransformPipeline(self._transforms)
                transformed = pipeline.transform(dataframe)

                if self._dlq_policy is not None:
                    router = QuarantineRouter(self._dlq_policy)
                    split_res = router.split(transformed)
                    valid_df = split_res.valid
                    dlq_df = split_res.quarantined
                    rows_valid = valid_df.count()
                    rows_quarantined = dlq_df.count()
                    rows_read = rows_valid + rows_quarantined
                else:
                    valid_df = transformed
                    rows_valid = valid_df.count()
                    rows_read = rows_valid

                stage.rows_processed = rows_read
                stage.rows_quarantined = rows_quarantined

                if not dry_run and self._lakehouse_sink is not None:
                    self._lakehouse_sink.write(valid_df)

            if not dry_run and partition is not None and offset is not None:
                mgr = self._build_checkpoint_manager()
                if mgr is not None:
                    current = mgr.load(self.job_id)
                    updated = mgr.commit_partition(
                        job_id=self.job_id,
                        partition=partition,
                        offset=offset,
                        expected_version=current.version,
                    )
                    cp_version = updated.version
                    cp_offsets = dict(updated.offsets)
                    self._recorder.record_partition(
                        PartitionMetrics(
                            job_id=self.job_id,
                            partition=partition,
                            offset=offset,
                            lag_records=0,
                            processing_ms=round((time.perf_counter() - start) * 1000, 2),
                        )
                    )

            elapsed = round(time.perf_counter() - start, 4)
            return PipelineResult(
                job_id=self.job_id,
                engine="spark",
                status="succeeded",
                rows_read=rows_read,
                rows_valid=rows_valid,
                rows_quarantined=rows_quarantined,
                duration_seconds=elapsed,
                checkpoint_version=cp_version,
                checkpoint_offsets=cp_offsets,
                prometheus_metrics=self._recorder.export_prometheus(),
            )
        except Exception as exc:
            elapsed = round(time.perf_counter() - start, 4)
            return PipelineResult(
                job_id=self.job_id,
                engine="spark",
                status="failed",
                rows_read=rows_read,
                rows_valid=rows_valid,
                rows_quarantined=rows_quarantined,
                duration_seconds=elapsed,
                checkpoint_version=cp_version,
                checkpoint_offsets=cp_offsets,
                prometheus_metrics=self._recorder.export_prometheus(),
                error=str(exc),
            )
