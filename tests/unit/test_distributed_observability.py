"""Unit tests for stage- and partition-level Prometheus and OTel observability."""

from __future__ import annotations

import pytest

from mini_marmaray.common.distributed import (
    DistributedMetricsRecorder,
    PartitionMetrics,
    StageMetrics,
)


def test_stage_timer_and_partition_metrics_export() -> None:
    recorder = DistributedMetricsRecorder(job_id="orders_etl")

    with recorder.stage_timer("transform_salted_join") as stage:
        stage.rows_processed = 1_000_000
        stage.rows_quarantined = 12
        stage.bytes_written = 52_428_800

    recorder.record_partition(
        PartitionMetrics(
            job_id="orders_etl",
            partition="orders:0",
            offset=4500,
            lag_records=25,
            processing_ms=14.2,
        )
    )

    prom = recorder.export_prometheus()
    prom = recorder.export_prometheus()
    assert (
        'marmaray_stage_rows_processed{job_id="orders_etl",'
        'stage="transform_salted_join",status="ok"} 1000000'
    ) in prom
    assert (
        'marmaray_stage_rows_quarantined{job_id="orders_etl",'
        'stage="transform_salted_join",status="ok"} 12'
    ) in prom
    assert 'marmaray_partition_lag_records{job_id="orders_etl",partition="orders:0"} 25' in prom

    otel = recorder.export_opentelemetry(service_name="obliq-lake")
    assert otel["stages"]["resource"]["service.name"] == "obliq-lake"
    assert len(otel["partitions"]["metrics"]) == 1


def test_stage_timer_records_error_status_on_exception() -> None:
    recorder = DistributedMetricsRecorder(job_id="orders_etl")

    with pytest.raises(RuntimeError, match="boom"):
        with recorder.stage_timer("sink_write"):
            raise RuntimeError("boom")

    assert len(recorder.stages) == 1
    assert recorder.stages[0].status == "error"


def test_observability_validation_errors() -> None:
    with pytest.raises(ValueError, match="stage_name must be non-empty"):
        StageMetrics(job_id="j1", stage_name=" ", duration_seconds=1.0)
    with pytest.raises(ValueError, match="lag_records must be non-negative"):
        PartitionMetrics(job_id="j1", partition="p0", offset=0, lag_records=-1)
