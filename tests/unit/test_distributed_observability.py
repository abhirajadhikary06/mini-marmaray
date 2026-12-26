"""Unit tests for stage- and partition-level Prometheus and OTel observability."""

from __future__ import annotations

from typing import Any

import pytest

import mini_marmaray.common.distributed.observability as observability_module
from mini_marmaray.common.distributed import (
    DistributedMetricsRecorder,
    OpenTelemetryMetricsExporter,
    OpenTelemetryPayloadExporter,
    PartitionMetrics,
    PrometheusPushExporter,
    PrometheusTextExporter,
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


def test_prometheus_exporter_escapes_special_label_characters() -> None:
    exporter = PrometheusTextExporter()
    stage_text = exporter.export_stages(
        [
            StageMetrics(
                job_id='job-"1"\\a\nb',
                stage_name='stage\n"quoted"',
                duration_seconds=1.25,
                rows_processed=10,
                status='ok\r\n"done"',
            )
        ]
    )
    expected_labels = r'job_id="job-\"1\"\\a\nb",stage="stage\n\"quoted\"",status="ok\r\n\"done\""'
    assert f"marmaray_stage_rows_processed{{{expected_labels}}} 10" in stage_text
    assert 'stage\n"quoted"' not in stage_text

    partition_text = exporter.export_partitions(
        [
            PartitionMetrics(
                job_id='job-"1"',
                partition='orders:0\n"part"\\1',
                offset=100,
                lag_records=3,
            )
        ]
    )
    assert (
        r'marmaray_partition_lag_records{job_id="job-\"1\"",partition="orders:0\n\"part\"\\1"} 3'
        in partition_text
    )


class FakePrometheusChild:
    def __init__(self, metric: FakePrometheusMetric, labels: dict[str, str]) -> None:
        self._metric = metric
        self._labels = labels

    def set(self, value: int | float) -> None:
        self._metric.samples.append((self._labels, "set", value))

    def inc(self, value: int | float) -> None:
        self._metric.samples.append((self._labels, "inc", value))


class FakePrometheusMetric:
    def __init__(self, name: str) -> None:
        self.name = name
        self.samples: list[tuple[dict[str, str], str, int | float]] = []

    def labels(self, **labels: str) -> FakePrometheusChild:
        return FakePrometheusChild(self, labels)


def test_prometheus_push_exporter_records_and_pushes_metrics() -> None:
    registry = object()
    metrics: dict[str, FakePrometheusMetric] = {}
    pushes: list[tuple[str, str, Any]] = []

    def metric_factory(
        name: str,
        description: str,
        *,
        labelnames: tuple[str, ...],
        registry: Any,
    ) -> FakePrometheusMetric:
        assert description
        assert labelnames
        metric = FakePrometheusMetric(name)
        metrics[name] = metric
        return metric

    def push_fn(gateway: str, *, job: str, registry: Any) -> None:
        pushes.append((gateway, job, registry))

    exporter = PrometheusPushExporter(
        "http://pushgateway:9091",
        job="orders",
        registry=registry,
        push_fn=push_fn,
        gauge_factory=metric_factory,
        counter_factory=metric_factory,
    )
    exporter.export_stages(
        [
            StageMetrics(
                job_id="job-1",
                stage_name="transform",
                duration_seconds=1.5,
                rows_processed=10,
                rows_quarantined=2,
                bytes_written=50,
            )
        ]
    )
    exporter.export_partitions(
        [
            PartitionMetrics(
                job_id="job-1",
                partition="topic:0",
                offset=100,
                lag_records=5,
                processing_ms=12.5,
            )
        ]
    )

    assert pushes == [
        ("http://pushgateway:9091", "orders", registry),
        ("http://pushgateway:9091", "orders", registry),
    ]
    assert metrics["marmaray_stage_duration_seconds"].samples[0][2] == 1.5
    assert metrics["marmaray_stage_rows_processed"].samples[0][2] == 10
    assert metrics["marmaray_stage_rows_quarantined"].samples[0][2] == 2
    assert metrics["marmaray_stage_bytes_written"].samples[0][2] == 50
    assert metrics["marmaray_partition_lag_records"].samples[0][2] == 5
    assert metrics["marmaray_partition_processing_ms"].samples[0][2] == 12.5


def test_runtime_exporters_report_missing_optional_dependencies(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_import_module = observability_module.import_module

    def import_without_prometheus(name: str) -> Any:
        if name == "prometheus_client":
            raise ImportError("prometheus-client unavailable")
        return real_import_module(name)

    monkeypatch.setattr(observability_module, "import_module", import_without_prometheus)
    with pytest.raises(RuntimeError, match=r"mini-marmaray\[prometheus\]"):
        PrometheusPushExporter("http://pushgateway:9091")

    def import_without_otel(name: str) -> Any:
        if name.startswith("opentelemetry.exporter"):
            raise ImportError("OpenTelemetry exporter unavailable")
        return real_import_module(name)

    monkeypatch.setattr(observability_module, "import_module", import_without_otel)
    with pytest.raises(RuntimeError, match=r"mini-marmaray\[otel\]"):
        OpenTelemetryMetricsExporter("http://collector:4318/v1/metrics")


class FakeOTelInstrument:
    def __init__(self, name: str) -> None:
        self.name = name
        self.measurements: list[tuple[int | float, dict[str, str]]] = []

    def record(self, value: int | float, attributes: dict[str, str]) -> None:
        self.measurements.append((value, attributes))

    def add(self, value: int | float, attributes: dict[str, str]) -> None:
        self.measurements.append((value, attributes))


class FakeOTelMeter:
    def __init__(self) -> None:
        self.instruments: dict[str, FakeOTelInstrument] = {}

    def create_histogram(self, name: str, **kwargs: Any) -> FakeOTelInstrument:
        return self._create(name, kwargs)

    def create_counter(self, name: str, **kwargs: Any) -> FakeOTelInstrument:
        return self._create(name, kwargs)

    def create_up_down_counter(self, name: str, **kwargs: Any) -> FakeOTelInstrument:
        return self._create(name, kwargs)

    def _create(self, name: str, kwargs: dict[str, Any]) -> FakeOTelInstrument:
        assert kwargs["description"]
        instrument = FakeOTelInstrument(name)
        self.instruments[name] = instrument
        return instrument


class FakeOTelPayloadExporter:
    def __init__(self) -> None:
        self.payloads: list[dict[str, Any]] = []

    def export(self, payload: dict[str, Any]) -> None:
        self.payloads.append(payload)


def test_opentelemetry_exporter_records_formats_and_flushes() -> None:
    meter = FakeOTelMeter()
    payload_exporter = FakeOTelPayloadExporter()
    flushes: list[str] = []
    exporter = OpenTelemetryMetricsExporter(
        "http://collector:4318/v1/metrics",
        service_name="orders",
        meter=meter,
        exporter=payload_exporter,
        force_flush_fn=lambda: flushes.append("flushed"),
    )
    stages = [
        StageMetrics(
            job_id="job-1",
            stage_name="transform",
            duration_seconds=1.5,
            rows_processed=10,
            rows_quarantined=2,
            bytes_written=50,
        )
    ]
    partitions = [
        PartitionMetrics(
            job_id="job-1",
            partition="topic:0",
            offset=100,
            lag_records=5,
            processing_ms=12.5,
        )
    ]

    stage_payload = exporter.export_stages(stages)
    partition_payload = exporter.export_partitions(partitions)

    assert stage_payload == OpenTelemetryPayloadExporter("orders").export_stages(stages)
    assert partition_payload == OpenTelemetryPayloadExporter("orders").export_partitions(partitions)
    assert payload_exporter.payloads == [stage_payload, partition_payload]
    assert flushes == ["flushed", "flushed"]
    assert meter.instruments["marmaray.stage.duration_seconds"].measurements[0][0] == 1.5
    assert meter.instruments["marmaray.stage.rows_processed"].measurements[0][0] == 10
    assert meter.instruments["marmaray.partition.lag_records"].measurements[0][0] == 5
    assert meter.instruments["marmaray.partition.processing_ms"].measurements[0][0] == 12.5
