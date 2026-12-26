"""Standalone Spark Parquet/ZSTD benchmark runner for Phase 8."""

from __future__ import annotations

import argparse
import json
import math
import resource
import time
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Literal

from mini_marmaray.common.distributed import (
    DistributedMetricsRecorder,
    KeySaltingTransform,
    SparkTuningConfig,
    StageMetrics,
)

ScaleTier = Literal["smoke", "10gb", "100gb", "1tb"]

TIER_BYTES: dict[ScaleTier, int] = {
    "smoke": 64 * 1024**2,
    "10gb": 10 * 1024**3,
    "100gb": 100 * 1024**3,
    "1tb": 1024**4,
}
DEFAULT_SMOKE_ROWS = 250_000
STATIC_SPARK_KEYS = {
    "spark.executor.memory",
    "spark.executor.memoryOverhead",
    "spark.driver.memory",
}


@dataclass(frozen=True)
class SparkBenchmarkConfig:
    """Configuration for a real PySpark Parquet/ZSTD benchmark."""

    tier: ScaleTier = "smoke"
    rows: int | None = None
    row_bytes: int = 1024
    partitions: int = 8
    salt_buckets: int = 16
    master: str = "local[*]"
    work_dir: str | Path = Path("artifacts/benchmark_data")
    output_dir: Path = Path("artifacts/benchmarks")

    def __post_init__(self) -> None:
        if self.rows is not None and self.rows <= 0:
            raise ValueError("rows must be positive")
        if self.row_bytes <= 0:
            raise ValueError("row_bytes must be positive")
        if self.partitions <= 0:
            raise ValueError("partitions must be positive")
        if self.salt_buckets <= 0:
            raise ValueError("salt_buckets must be positive")


@dataclass(frozen=True)
class SparkBenchmarkReport:
    """Measured Spark run metrics."""

    tier: ScaleTier
    mode: str
    measured: bool
    master: str
    target_bytes: int
    row_bytes: int
    rows_processed: int
    logical_bytes_processed: int
    output_bytes: int
    elapsed_seconds: float
    throughput_mb_per_sec: float
    logical_throughput_mb_per_sec: float
    peak_rss_mb: float
    applied_runtime_conf: dict[str, str]
    skipped_static_conf: list[str]
    stages: list[dict[str, Any]]


def _peak_rss_mb() -> float:
    rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return round(rss_kb / 1024.0, 2)


def _dir_size_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def _rows_to_process(config: SparkBenchmarkConfig) -> int:
    if config.rows is not None:
        return config.rows
    if config.tier == "smoke":
        return DEFAULT_SMOKE_ROWS
    return math.ceil(TIER_BYTES[config.tier] / config.row_bytes)


def _prepare_output_path(spark: Any, raw_path: str) -> tuple[Any, Any]:
    """Delete an old benchmark output through Hadoop FS, including remote filesystems."""
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(raw_path)
    filesystem = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
    if filesystem.exists(hadoop_path) and not filesystem.delete(hadoop_path, True):
        raise RuntimeError(f"Could not remove existing benchmark output: {raw_path}")
    parent = hadoop_path.getParent()
    if parent is not None and not filesystem.exists(parent) and not filesystem.mkdirs(parent):
        raise RuntimeError(f"Could not create benchmark output parent directory: {parent}")
    return filesystem, hadoop_path


def _hadoop_dir_size_bytes(spark: Any, raw_path: str) -> int:
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(raw_path)
    filesystem = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
    return int(filesystem.getContentSummary(hadoop_path).getLength())


def _apply_runtime_spark_conf(
    spark: Any,
    tuning: SparkTuningConfig,
    *,
    is_local_master: bool,
) -> tuple[dict[str, str], list[str]]:
    """Apply runtime/SQL Spark configs; skip static JVM memory keys on local[*]."""
    applied: dict[str, str] = {}
    skipped: list[str] = []

    for key, value in tuning.to_spark_conf().items():
        if is_local_master and key in STATIC_SPARK_KEYS:
            skipped.append(key)
            continue
        spark.conf.set(key, value)
        applied[key] = value

    return applied, skipped


def run_spark_benchmark(config: SparkBenchmarkConfig) -> SparkBenchmarkReport:
    """Write a tier-sized synthetic DataFrame to Parquet with ZSTD compression."""
    try:
        from pyspark.sql import SparkSession
        from pyspark.sql import functions as f
    except ImportError as exc:
        raise RuntimeError("pyspark is required to run distributed_scale_spark.py.") from exc

    rows = _rows_to_process(config)
    logical_bytes = rows * config.row_bytes
    output_path = f"{str(config.work_dir).rstrip('/')}/spark_{config.tier}"

    tuning = SparkTuningConfig(
        shuffle_partitions=config.partitions,
        skew_join_enabled=True,
    )
    salter = KeySaltingTransform(key_columns=["entity_id"], salt_buckets=config.salt_buckets)

    builder = SparkSession.builder.appName(f"marmaray-spark-bench-{config.tier}").master(
        config.master
    )
    is_local_master = config.master.startswith("local")
    if not is_local_master:
        conf_map = tuning.to_spark_conf()
        for key in STATIC_SPARK_KEYS:
            if key in conf_map:
                builder = builder.config(key, conf_map[key])

    spark = builder.getOrCreate()
    recorder = DistributedMetricsRecorder(job_id=f"spark_{config.tier}")

    start = time.perf_counter()
    try:
        applied_conf, skipped_static = _apply_runtime_spark_conf(
            spark,
            tuning,
            is_local_master=is_local_master,
        )
        with recorder.stage_timer("spark_range_salt_write_parquet_zstd") as stage:
            salt_expr = f.expr(f"pmod(abs(hash(entity_id)), {config.salt_buckets})")
            payload_blocks = [
                f.sha2(
                    f.concat(f.col("id").cast("string"), f.lit(f":{block_index}")),
                    256,
                )
                for block_index in range(math.ceil(config.row_bytes / 64))
            ]
            payload = f.concat(*payload_blocks).substr(1, config.row_bytes)
            df = (
                spark.range(0, rows, numPartitions=config.partitions)
                .withColumn("entity_id", f.col("id") % 10_000)
                .withColumn(salter.salt_column, salt_expr)
                .withColumn("payload", payload)
                .drop(salter.salt_column)
            )
            filesystem, hadoop_path = _prepare_output_path(spark, output_path)
            df.write.mode("overwrite").option("compression", "zstd").parquet(output_path)
            output_bytes = int(filesystem.getContentSummary(hadoop_path).getLength())
            stage.rows_processed = rows
            stage.bytes_written = output_bytes
    finally:
        spark.stop()

    elapsed = max(recorder.stages[-1].duration_seconds, time.perf_counter() - start, 1e-6)
    throughput_mb_per_sec = round((output_bytes / (1024**2)) / elapsed, 2)
    logical_throughput_mb_per_sec = round((logical_bytes / (1024**2)) / elapsed, 2)

    stages: list[StageMetrics] = recorder.stages
    return SparkBenchmarkReport(
        tier=config.tier,
        mode="spark",
        measured=True,
        master=config.master,
        target_bytes=TIER_BYTES[config.tier],
        row_bytes=config.row_bytes,
        rows_processed=rows,
        logical_bytes_processed=logical_bytes,
        output_bytes=output_bytes,
        elapsed_seconds=round(elapsed, 4),
        throughput_mb_per_sec=throughput_mb_per_sec,
        logical_throughput_mb_per_sec=logical_throughput_mb_per_sec,
        peak_rss_mb=_peak_rss_mb(),
        applied_runtime_conf=applied_conf,
        skipped_static_conf=skipped_static,
        stages=[asdict(s) for s in stages],
    )


def write_spark_reports(
    reports: Sequence[SparkBenchmarkReport],
    output_dir: Path,
) -> Path:
    """Merge benchmark results and write a single JSON and Markdown comparison."""
    output_dir.mkdir(parents=True, exist_ok=True)
    json_path = output_dir / "phase8_spark_benchmark.json"
    existing: dict[str, dict[str, Any]] = {}
    if json_path.exists():
        loaded = json.loads(json_path.read_text(encoding="utf-8"))
        if isinstance(loaded, list):
            existing = {
                item["tier"]: item
                for item in loaded
                if isinstance(item, dict) and isinstance(item.get("tier"), str)
            }
    for report in reports:
        existing[report.tier] = asdict(report)

    tier_order = ("smoke", "10gb", "100gb", "1tb")
    ordered = sorted(
        existing.values(),
        key=lambda record: (
            tier_order.index(record["tier"]) if record["tier"] in tier_order else len(tier_order)
        ),
    )
    json_path.write_text(json.dumps(ordered, indent=2) + "\n", encoding="utf-8")

    lines = [
        "# Phase 8 Spark Benchmark Comparison",
        "",
        "Payload target uses binary GiB/TiB units. Output size is the actual compressed "
        "Parquet/ZSTD dataset size; throughput columns distinguish logical payload from "
        "physical output. RSS is the driver process high-water mark.",
        "",
        "| Tier | Master | Rows | Row bytes | Logical payload (GiB) | Output (GiB) "
        "| Elapsed (s) | Logical MB/s | Output MB/s | Driver RSS (MB) |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for record in ordered:
        logical_bytes = record.get("logical_bytes_processed")
        logical_gib = "n/a" if logical_bytes is None else f"{logical_bytes / (1024**3):.2f}"
        output_gib = f"{record['output_bytes'] / (1024**3):.2f}"
        logical_throughput = record.get("logical_throughput_mb_per_sec", "n/a")
        lines.append(
            f"| {record['tier']} | {record.get('master', 'n/a')} "
            f"| {record['rows_processed']} | {record.get('row_bytes', 'n/a')} "
            f"| {logical_gib} | {output_gib} | {record['elapsed_seconds']} "
            f"| {logical_throughput} | {record['throughput_mb_per_sec']} "
            f"| {record['peak_rss_mb']} |"
        )
    md_path = output_dir / "phase8_spark_benchmark.md"
    md_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return md_path


def write_spark_report(report: SparkBenchmarkReport, output_dir: Path) -> Path:
    """Write or update the consolidated report with one Spark run."""
    return write_spark_reports([report], output_dir)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run sequential Spark Parquet/ZSTD scale benchmarks."
    )
    tiers_group = parser.add_mutually_exclusive_group()
    tiers_group.add_argument("--tier", choices=["smoke", "10gb", "100gb", "1tb"])
    tiers_group.add_argument(
        "--tiers",
        nargs="+",
        choices=["smoke", "10gb", "100gb", "1tb"],
        help="Run multiple tiers sequentially and update one comparison report.",
    )
    parser.add_argument(
        "--rows",
        type=int,
        default=None,
        help="Override row count (mainly for smoke tests); by default scale tiers use row-bytes.",
    )
    parser.add_argument("--row-bytes", type=int, default=1024)
    parser.add_argument("--partitions", type=int, default=8)
    parser.add_argument("--salt-buckets", type=int, default=16)
    parser.add_argument("--master", default="local[*]")
    parser.add_argument("--work-dir", default="artifacts/benchmark_data")
    parser.add_argument("--output-dir", type=Path, default=Path("artifacts/benchmarks"))
    args = parser.parse_args()

    tiers: list[ScaleTier] = args.tiers or [args.tier or "smoke"]
    if len(set(tiers)) != len(tiers):
        parser.error("--tiers must not contain duplicate tiers")

    for tier in tiers:
        config = SparkBenchmarkConfig(
            tier=tier,
            rows=args.rows,
            row_bytes=args.row_bytes,
            partitions=args.partitions,
            salt_buckets=args.salt_buckets,
            master=args.master,
            work_dir=args.work_dir,
            output_dir=args.output_dir,
        )
        rows = _rows_to_process(config)
        logical_gib = rows * config.row_bytes / (1024**3)
        print(
            f"Running {tier}: {rows:,} rows, approximately {logical_gib:.2f} GiB "
            f"of payload, {config.partitions} partitions on {config.master}",
            flush=True,
        )
        report = run_spark_benchmark(config)
        md_path = write_spark_report(report, config.output_dir)
        print(f"Recorded {tier}; comparison report: {md_path}", flush=True)

    md_path = args.output_dir / "phase8_spark_benchmark.md"
    print(f"Wrote Spark benchmark report to {md_path}")


if __name__ == "__main__":
    main()
