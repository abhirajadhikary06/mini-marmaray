"""Standalone Spark Parquet/ZSTD benchmark runner for Phase 8."""

from __future__ import annotations

import argparse
import json
import resource
import shutil
import time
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

STATIC_SPARK_KEYS = {
    "spark.executor.memory",
    "spark.executor.memoryOverhead",
    "spark.driver.memory",
}


@dataclass(frozen=True)
class SparkBenchmarkConfig:
    """Configuration for a real PySpark Parquet/ZSTD benchmark."""

    tier: ScaleTier = "smoke"
    rows: int = 250_000
    partitions: int = 8
    salt_buckets: int = 16
    master: str = "local[*]"
    work_dir: Path = Path("artifacts/benchmark_data")
    output_dir: Path = Path("artifacts/benchmarks")


@dataclass(frozen=True)
class SparkBenchmarkReport:
    """Measured Spark run metrics."""

    tier: ScaleTier
    mode: str
    measured: bool
    master: str
    rows_processed: int
    output_bytes: int
    elapsed_seconds: float
    throughput_mb_per_sec: float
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
    """Execute a real SparkSession DataFrame write to Parquet with ZSTD compression."""
    try:
        from pyspark.sql import SparkSession
        from pyspark.sql import functions as f
    except ImportError as exc:
        raise RuntimeError("pyspark is required to run distributed_scale_spark.py.") from exc

    out_dir = config.work_dir / f"spark_{config.tier}"
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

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
            df = (
                spark.range(0, config.rows, numPartitions=config.partitions)
                .withColumn("entity_id", f.col("id") % 10_000)
                .withColumn(salter.salt_column, salt_expr)
                .withColumn("payload", f.concat(f.lit("row-"), f.col("id").cast("string")))
                .drop(salter.salt_column)
            )
            (
                df.write.mode("overwrite")
                .option("compression", "zstd")
                .parquet(str(out_dir))
            )
            stage.rows_processed = config.rows
            stage.bytes_written = _dir_size_bytes(out_dir)
    finally:
        spark.stop()

    elapsed = max(recorder.stages[-1].duration_seconds, time.perf_counter() - start, 1e-6)
    output_bytes = _dir_size_bytes(out_dir)
    throughput_mb_per_sec = round((output_bytes / (1024**2)) / elapsed, 2)

    stages: list[StageMetrics] = recorder.stages
    return SparkBenchmarkReport(
        tier=config.tier,
        mode="spark",
        measured=True,
        master=config.master,
        rows_processed=config.rows,
        output_bytes=output_bytes,
        elapsed_seconds=round(elapsed, 4),
        throughput_mb_per_sec=throughput_mb_per_sec,
        peak_rss_mb=_peak_rss_mb(),
        applied_runtime_conf=applied_conf,
        skipped_static_conf=skipped_static,
        stages=[asdict(s) for s in stages],
    )


def write_spark_report(report: SparkBenchmarkReport, output_dir: Path) -> Path:
    """Write JSON and Markdown reports for the Spark run."""
    output_dir.mkdir(parents=True, exist_ok=True)
    json_path = output_dir / "phase8_spark_benchmark.json"
    json_path.write_text(json.dumps([asdict(report)], indent=2) + "\n", encoding="utf-8")

    out_mb = round(report.output_bytes / (1024**2), 2)
    lines = [
        "# Phase 8 Spark Benchmark Report",
        "",
        "| Tier | Mode | Measured | Master | Rows | Output (MB) | Elapsed (s) | MB/s | RSS (MB) |",
        "| --- | --- | :---: | --- | ---: | ---: | ---: | ---: | ---: |",
        f"| {report.tier} | {report.mode} | yes | {report.master} "
        f"| {report.rows_processed} | {out_mb} | {report.elapsed_seconds} "
        f"| {report.throughput_mb_per_sec} | {report.peak_rss_mb} |",
    ]
    md_path = output_dir / "phase8_spark_benchmark.md"
    md_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return md_path


def main() -> None:
    parser = argparse.ArgumentParser(description="Run real Spark Parquet/ZSTD benchmark.")
    parser.add_argument("--tier", default="smoke", choices=["smoke", "10gb", "100gb", "1tb"])
    parser.add_argument("--rows", type=int, default=250_000)
    parser.add_argument("--partitions", type=int, default=8)
    parser.add_argument("--salt-buckets", type=int, default=16)
    parser.add_argument("--master", default="local[*]")
    parser.add_argument("--work-dir", type=Path, default=Path("artifacts/benchmark_data"))
    parser.add_argument("--output-dir", type=Path, default=Path("artifacts/benchmarks"))
    args = parser.parse_args()

    config = SparkBenchmarkConfig(
        tier=args.tier,
        rows=args.rows,
        partitions=args.partitions,
        salt_buckets=args.salt_buckets,
        master=args.master,
        work_dir=args.work_dir,
        output_dir=args.output_dir,
    )
    report = run_spark_benchmark(config)
    md_path = write_spark_report(report, config.output_dir)
    print(f"Wrote Spark benchmark report to {md_path}")


if __name__ == "__main__":
    main()