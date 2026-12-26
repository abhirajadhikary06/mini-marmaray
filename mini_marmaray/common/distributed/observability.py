"""Stage- and partition-level observability metrics for Prometheus and OpenTelemetry."""

from __future__ import annotations

import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Protocol


@dataclass(frozen=True)
class StageMetrics:
    """Aggregated telemetry for a single distributed pipeline stage."""

    job_id: str
    stage_name: str
    duration_seconds: float
    rows_processed: int = 0
    rows_quarantined: int = 0
    bytes_written: int = 0
    status: str = "ok"

    def __post_init__(self) -> None:
        if not self.job_id.strip():
            raise ValueError("job_id must be non-empty")
        if not self.stage_name.strip():
            raise ValueError("stage_name must be non-empty")
        if self.duration_seconds < 0:
            raise ValueError("duration_seconds must be non-negative")


@dataclass(frozen=True)
class PartitionMetrics:
    """Telemetry snapshot for an individual partition or stream shard."""

    job_id: str
    partition: str
    offset: int | str
    lag_records: int = 0
    processing_ms: float = 0.0

    def __post_init__(self) -> None:
        if not self.partition.strip():
            raise ValueError("partition must be non-empty")
        if self.lag_records < 0:
            raise ValueError("lag_records must be non-negative")
        if self.processing_ms < 0:
            raise ValueError("processing_ms must be non-negative")


class MetricsExporterProtocol(Protocol):
    """Exporter interface for Prometheus, OpenTelemetry, or custom sinks."""

    def export_stages(self, stages: list[StageMetrics]) -> Any: ...

    def export_partitions(self, partitions: list[PartitionMetrics]) -> Any: ...


def _escape_prometheus_label_value(value: str) -> str:
    """Escape special characters in a Prometheus label value."""
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\r", "\\r").replace("\n", "\\n")


class PrometheusTextExporter:
    """Formats stage and partition metrics in Prometheus exposition text format."""

    def export_stages(self, stages: list[StageMetrics]) -> str:
        lines = [
            "# HELP marmaray_stage_duration_seconds Duration of distributed pipeline stages.",
            "# TYPE marmaray_stage_duration_seconds gauge",
            "# HELP marmaray_stage_rows_processed Total rows processed per stage.",
            "# TYPE marmaray_stage_rows_processed counter",
            "# HELP marmaray_stage_rows_quarantined Rows routed to DLQ per stage.",
            "# TYPE marmaray_stage_rows_quarantined counter",
            "# HELP marmaray_stage_bytes_written Bytes written per stage.",
            "# TYPE marmaray_stage_bytes_written counter",
        ]
        for s in stages:
            job_id = _escape_prometheus_label_value(s.job_id)
            stage_name = _escape_prometheus_label_value(s.stage_name)
            status = _escape_prometheus_label_value(s.status)
            labels = f'job_id="{job_id}",stage="{stage_name}",status="{status}"'
            lines.append(f"marmaray_stage_duration_seconds{{{labels}}} {s.duration_seconds:.6f}")
            lines.append(f"marmaray_stage_rows_processed{{{labels}}} {s.rows_processed}")
            lines.append(f"marmaray_stage_rows_quarantined{{{labels}}} {s.rows_quarantined}")
            lines.append(f"marmaray_stage_bytes_written{{{labels}}} {s.bytes_written}")
        return "\n".join(lines) + "\n"

    def export_partitions(self, partitions: list[PartitionMetrics]) -> str:
        lines = [
            "# HELP marmaray_partition_lag_records Consumer/reader lag per partition.",
            "# TYPE marmaray_partition_lag_records gauge",
            "# HELP marmaray_partition_processing_ms Processing time per partition in ms.",
            "# TYPE marmaray_partition_processing_ms gauge",
        ]
        for p in partitions:
            job_id = _escape_prometheus_label_value(p.job_id)
            partition = _escape_prometheus_label_value(p.partition)
            labels = f'job_id="{job_id}",partition="{partition}"'
            lines.append(f"marmaray_partition_lag_records{{{labels}}} {p.lag_records}")
            lines.append(f"marmaray_partition_processing_ms{{{labels}}} {p.processing_ms:.3f}")
        return "\n".join(lines) + "\n"


class OpenTelemetryPayloadExporter:
    """Formats metrics into an OTLP-style JSON-compatible resource metrics payload."""

    def __init__(self, service_name: str = "mini-marmaray") -> None:
        if not service_name.strip():
            raise ValueError("service_name must be non-empty")
        self._service_name = service_name

    def export_stages(self, stages: list[StageMetrics]) -> dict[str, Any]:
        return {
            "resource": {"service.name": self._service_name},
            "scope": "mini_marmaray.distributed.stages",
            "metrics": [
                {
                    "name": "marmaray.stage.duration_seconds",
                    "value": s.duration_seconds,
                    "attributes": {
                        "job.id": s.job_id,
                        "stage.name": s.stage_name,
                        "status": s.status,
                    },
                }
                for s in stages
            ]
            + [
                {
                    "name": "marmaray.stage.rows_processed",
                    "value": s.rows_processed,
                    "attributes": {"job.id": s.job_id, "stage.name": s.stage_name},
                }
                for s in stages
            ],
        }

    def export_partitions(self, partitions: list[PartitionMetrics]) -> dict[str, Any]:
        return {
            "resource": {"service.name": self._service_name},
            "scope": "mini_marmaray.distributed.partitions",
            "metrics": [
                {
                    "name": "marmaray.partition.lag_records",
                    "value": p.lag_records,
                    "attributes": {"job.id": p.job_id, "partition": p.partition},
                }
                for p in partitions
            ],
        }


@dataclass
class _StageTimerState:
    rows_processed: int = 0
    rows_quarantined: int = 0
    bytes_written: int = 0
    status: str = "ok"


class DistributedMetricsRecorder:
    """Collects stage and partition metrics and exports them to Prometheus/OTel."""

    def __init__(self, job_id: str) -> None:
        if not job_id.strip():
            raise ValueError("job_id must be non-empty")
        self._job_id = job_id
        self._stages: list[StageMetrics] = []
        self._partitions: dict[str, PartitionMetrics] = {}

    @property
    def stages(self) -> list[StageMetrics]:
        return list(self._stages)

    @property
    def partitions(self) -> list[PartitionMetrics]:
        return list(self._partitions.values())

    def record_stage(self, metrics: StageMetrics) -> None:
        self._stages.append(metrics)

    def record_partition(self, metrics: PartitionMetrics) -> None:
        self._partitions[metrics.partition] = metrics

    @contextmanager
    def stage_timer(self, stage_name: str) -> Iterator[_StageTimerState]:
        """Context manager that measures elapsed time and records a ``StageMetrics`` entry."""
        state = _StageTimerState()
        start = time.perf_counter()
        try:
            yield state
        except Exception:
            state.status = "error"
            raise
        finally:
            elapsed = time.perf_counter() - start
            self.record_stage(
                StageMetrics(
                    job_id=self._job_id,
                    stage_name=stage_name,
                    duration_seconds=elapsed,
                    rows_processed=state.rows_processed,
                    rows_quarantined=state.rows_quarantined,
                    bytes_written=state.bytes_written,
                    status=state.status,
                )
            )

    def export_prometheus(self) -> str:
        """Render both stage and partition metrics in Prometheus exposition format."""
        exporter = PrometheusTextExporter()
        return exporter.export_stages(self._stages) + exporter.export_partitions(self.partitions)

    def export_opentelemetry(self, service_name: str = "mini-marmaray") -> dict[str, Any]:
        """Render both stage and partition metrics into an OTLP-style payload."""
        exporter = OpenTelemetryPayloadExporter(service_name=service_name)
        return {
            "stages": exporter.export_stages(self._stages),
            "partitions": exporter.export_partitions(self.partitions),
        }
