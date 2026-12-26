"""Stage- and partition-level observability metrics for Prometheus and OpenTelemetry."""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from importlib import import_module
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


class PrometheusPushExporter:
    """Pushes stage and partition metrics to a Prometheus Pushgateway."""

    def __init__(
        self,
        gateway: str,
        job: str = "mini-marmaray",
        *,
        registry: Any | None = None,
        push_fn: Callable[..., Any] | None = None,
        gauge_factory: Callable[..., Any] | None = None,
        counter_factory: Callable[..., Any] | None = None,
        push_add: bool = False,
    ) -> None:
        if not gateway.strip():
            raise ValueError("gateway must be non-empty")
        if not job.strip():
            raise ValueError("job must be non-empty")

        registry_factory: Callable[[], Any] | None = None
        default_push_fn: Callable[..., Any] | None = None
        default_gauge_factory: Callable[..., Any] | None = None
        default_counter_factory: Callable[..., Any] | None = None
        if registry is None or push_fn is None or gauge_factory is None or counter_factory is None:
            try:
                client: Any = import_module("prometheus_client")
            except ImportError as exc:
                raise RuntimeError(
                    "prometheus-client is required for PrometheusPushExporter; "
                    "install with `pip install mini-marmaray[prometheus]`"
                ) from exc

            registry_factory = client.CollectorRegistry
            default_push_fn = getattr(
                client, "pushadd_to_gateway" if push_add else "push_to_gateway"
            )
            default_gauge_factory = client.Gauge
            default_counter_factory = client.Counter

        if registry is None:
            assert registry_factory is not None
            registry = registry_factory()
        if push_fn is None:
            assert default_push_fn is not None
            push_fn = default_push_fn
        if gauge_factory is None:
            assert default_gauge_factory is not None
            gauge_factory = default_gauge_factory
        if counter_factory is None:
            assert default_counter_factory is not None
            counter_factory = default_counter_factory

        self._gateway = gateway
        self._job = job
        self._registry = registry
        self._push_fn = push_fn
        self._stage_duration = gauge_factory(
            "marmaray_stage_duration_seconds",
            "Duration of distributed pipeline stages.",
            labelnames=("job_id", "stage", "status"),
            registry=registry,
        )
        self._stage_rows_processed = counter_factory(
            "marmaray_stage_rows_processed",
            "Total rows processed per stage.",
            labelnames=("job_id", "stage", "status"),
            registry=registry,
        )
        self._stage_rows_quarantined = counter_factory(
            "marmaray_stage_rows_quarantined",
            "Rows routed to DLQ per stage.",
            labelnames=("job_id", "stage", "status"),
            registry=registry,
        )
        self._stage_bytes_written = counter_factory(
            "marmaray_stage_bytes_written",
            "Bytes written per stage.",
            labelnames=("job_id", "stage", "status"),
            registry=registry,
        )
        self._partition_lag = gauge_factory(
            "marmaray_partition_lag_records",
            "Consumer/reader lag per partition.",
            labelnames=("job_id", "partition"),
            registry=registry,
        )
        self._partition_processing = gauge_factory(
            "marmaray_partition_processing_ms",
            "Processing time per partition in ms.",
            labelnames=("job_id", "partition"),
            registry=registry,
        )

    def _push(self) -> None:
        self._push_fn(self._gateway, job=self._job, registry=self._registry)

    def export_stages(self, stages: list[StageMetrics]) -> None:
        for stage in stages:
            labels = {
                "job_id": stage.job_id,
                "stage": stage.stage_name,
                "status": stage.status,
            }
            self._stage_duration.labels(**labels).set(stage.duration_seconds)
            self._stage_rows_processed.labels(**labels).inc(stage.rows_processed)
            self._stage_rows_quarantined.labels(**labels).inc(stage.rows_quarantined)
            self._stage_bytes_written.labels(**labels).inc(stage.bytes_written)
        self._push()

    def export_partitions(self, partitions: list[PartitionMetrics]) -> None:
        for partition in partitions:
            labels = {"job_id": partition.job_id, "partition": partition.partition}
            self._partition_lag.labels(**labels).set(partition.lag_records)
            self._partition_processing.labels(**labels).set(partition.processing_ms)
        self._push()


class OpenTelemetryMetricsExporter:
    """Records stage and partition metrics and flushes them to an OTLP endpoint.

    Inject a meter and/or payload exporter for deterministic tests without
    loading the optional OpenTelemetry packages.
    """

    def __init__(
        self,
        endpoint: str,
        service_name: str = "mini-marmaray",
        *,
        meter: Any | None = None,
        exporter: Any | None = None,
        force_flush_fn: Callable[[], Any] | None = None,
    ) -> None:
        if not endpoint.strip():
            raise ValueError("endpoint must be non-empty")
        if not service_name.strip():
            raise ValueError("service_name must be non-empty")

        self._endpoint = endpoint
        self._service_name = service_name
        self._formatter = OpenTelemetryPayloadExporter(service_name=service_name)

        if meter is None and exporter is None and force_flush_fn is None:
            try:
                otlp_exporter_module: Any = import_module(
                    "opentelemetry.exporter.otlp.proto.http.metric_exporter"
                )
                metrics_module: Any = import_module("opentelemetry.sdk.metrics")
                metrics_export_module: Any = import_module("opentelemetry.sdk.metrics.export")
                resources_module: Any = import_module("opentelemetry.sdk.resources")
            except ImportError as exc:
                raise RuntimeError(
                    "OpenTelemetry SDK/OTLP packages are required for "
                    "OpenTelemetryMetricsExporter; install with `pip install "
                    "mini-marmaray[otel]`"
                ) from exc

            otlp_exporter = exporter or otlp_exporter_module.OTLPMetricExporter(endpoint=endpoint)
            reader = metrics_export_module.PeriodicExportingMetricReader(otlp_exporter)
            provider = metrics_module.MeterProvider(
                resource=resources_module.Resource.create({"service.name": service_name}),
                metric_readers=[reader],
            )
            meter = provider.get_meter("mini_marmaray.distributed")
            force_flush_fn = provider.force_flush
        self._force_flush_fn = force_flush_fn or (lambda: None)
        self._meter = meter
        self._payload_exporter = exporter
        if meter is not None:
            self._stage_duration = meter.create_histogram(
                "marmaray.stage.duration_seconds",
                unit="s",
                description="Duration of distributed pipeline stages.",
            )
            self._stage_rows_processed = meter.create_counter(
                "marmaray.stage.rows_processed",
                unit="{row}",
                description="Total rows processed per stage.",
            )
            self._stage_rows_quarantined = meter.create_counter(
                "marmaray.stage.rows_quarantined",
                unit="{row}",
                description="Rows routed to DLQ per stage.",
            )
            self._stage_bytes_written = meter.create_counter(
                "marmaray.stage.bytes_written",
                unit="By",
                description="Bytes written per stage.",
            )
            self._partition_lag = meter.create_up_down_counter(
                "marmaray.partition.lag_records",
                unit="{record}",
                description="Consumer/reader lag per partition.",
            )
            self._partition_processing = meter.create_histogram(
                "marmaray.partition.processing_ms",
                unit="ms",
                description="Processing time per partition in milliseconds.",
            )
        self._partition_lag_values: dict[tuple[str, str], int] = {}

    def export_stages(self, stages: list[StageMetrics]) -> dict[str, Any]:
        payload = self._formatter.export_stages(stages)
        if self._meter is not None:
            for stage in stages:
                attributes = {
                    "job.id": stage.job_id,
                    "stage.name": stage.stage_name,
                    "status": stage.status,
                }
                self._stage_duration.record(stage.duration_seconds, attributes)
                self._stage_rows_processed.add(stage.rows_processed, attributes)
                self._stage_rows_quarantined.add(stage.rows_quarantined, attributes)
                self._stage_bytes_written.add(stage.bytes_written, attributes)
        if self._payload_exporter is not None and hasattr(self._payload_exporter, "export"):
            self._payload_exporter.export(payload)
        self._force_flush_fn()
        return payload

    def export_partitions(self, partitions: list[PartitionMetrics]) -> dict[str, Any]:
        payload = self._formatter.export_partitions(partitions)
        if self._meter is not None:
            for partition in partitions:
                attributes = {"job.id": partition.job_id, "partition": partition.partition}
                key = (partition.job_id, partition.partition)
                previous_lag = self._partition_lag_values.get(key, 0)
                self._partition_lag.add(partition.lag_records - previous_lag, attributes)
                self._partition_lag_values[key] = partition.lag_records
                self._partition_processing.record(partition.processing_ms, attributes)
        if self._payload_exporter is not None and hasattr(self._payload_exporter, "export"):
            self._payload_exporter.export(payload)
        self._force_flush_fn()
        return payload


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
