"""Scale benchmark runner supporting dry projections, local Parquet/ZSTD, and Spark."""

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
    apply_spark_tuning,
)

ScaleTier = Literal["10gb", "100gb", "1tb", "smoke"]
BenchmarkMode = Literal["dry", "local", "spark"]

TIER_BYTES: dict[ScaleTier, int] = {
    "smoke": 64 * 1024**2,
    "10gb": 10 * 1024**3,
    "100gb": 100 * 1024**3,
    "1tb": 1024 * 1024**3,
}

TIER_ORDER: dict[str, int] = {
    "smoke": 0,
    "10gb": 1,
    "100gb": 2,
    "1tb": 3,
}


@dataclass(frozen=True)
class RealBenchmarkConfig:
    """Configuration for a benchmark run across dry, local, or Spark modes."""

    tier: ScaleTier
    mode: BenchmarkMode = "local"
    rows: int = 250_000
    batch_rows: int = 50_000
    partitions: int = 8
    salt_buckets: int = 16
    work_dir: Path = Path("artifacts/benchmark_data")


@dataclass(frozen=True)
class RealBenchmarkReport:
    """Measured or projected benchmark result."""

    tier: ScaleTier
    mode: BenchmarkMode
    measured: bool
    rows_processed: int
    output_bytes: int
    elapsed_seconds: float
    throughput_mb_per_sec: float
    peak_rss_mb: float
    engine_detail: str
    stages: list[dict[str, Any]]


def _peak_rss_mb() -> float:
    rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return round(rss_kb / 1024.0, 2)


def _dir_size_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def _run_local_parquet_zstd(
    config: RealBenchmarkConfig,
) -> tuple[int, float, str, list[StageMetrics]]:
    """Write real Parquet/ZSTD files using PyArrow when available."""
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise RuntimeError(
            "pyarrow is required for mode='local'. Install it or use mode='dry'/'spark'."
        ) from exc

    recorder = DistributedMetricsRecorder(job_id=f"local_{config.tier}")
    out_dir = config.work_dir / f"local_{config.tier}"
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    written_rows = 0
    part_idx = 0

    with recorder.stage_timer("generate_salt_and_write_parquet_zstd") as stage:
        while written_rows < config.rows:
            n = min(config.batch_rows, config.rows - written_rows)
            entity_ids = [i % 10_000 for i in range(written_rows, written_rows + n)]
            salts = [eid % config.salt_buckets for eid in entity_ids]
            payloads = [
                f"payload-{i:012d}-{'x' * 64}" for i in range(written_rows, written_rows + n)
            ]

            table = pa.table(
                {
                    "entity_id": entity_ids,
                    "_salt": salts,
                    "payload": payloads,
                }
            )
            pq.write_table(
                table,
                out_dir / f"part-{part_idx:05d}.parquet",
                compression="zstd",
            )
            written_rows += n
            part_idx += 1

        stage.rows_processed = written_rows
        stage.bytes_written = _dir_size_bytes(out_dir)

    output_bytes = _dir_size_bytes(out_dir)
    elapsed = recorder.stages[-1].duration_seconds
    return output_bytes, elapsed, "pyarrow.parquet(compression=zstd)", recorder.stages


def _run_spark_parquet_zstd(
    config: RealBenchmarkConfig,
) -> tuple[int, float, str, list[StageMetrics]]:
    """Run a real SparkSession DataFrame benchmark writing Parquet/ZSTD."""
    try:
        from pyspark.sql import SparkSession
        from pyspark.sql import functions as f
    except ImportError as exc:
        raise RuntimeError("pyspark is required for mode='spark'.") from exc

    recorder = DistributedMetricsRecorder(job_id=f"spark_{config.tier}")
    out_dir = config.work_dir / f"spark_{config.tier}"
    if out_dir.exists():
        shutil.rmtree(out_dir)

    tuning = SparkTuningConfig(
        shuffle_partitions=config.partitions,
        skew_join_enabled=True,
    )
    spark = (
        SparkSession.builder.appName(f"marmaray-bench-{config.tier}")
        .master("local[*]")
        .getOrCreate()
    )
    try:
        apply_spark_tuning(spark, tuning)
        with recorder.stage_timer("spark_range_salt_write_parquet_zstd") as stage:
            df = (
                spark.range(0, config.rows, numPartitions=config.partitions)
                .withColumn("entity_id", f.col("id") % 10_000)
                .withColumn("_salt", f.pmod(f.abs(f.hash("entity_id")), config.salt_buckets))
                .withColumn("payload", f.repeat(f.lit("x"), 64))
                .drop("_salt")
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

    output_bytes = _dir_size_bytes(out_dir)
    elapsed = recorder.stages[-1].duration_seconds
    return output_bytes, elapsed, "pyspark.sql(parquet,zstd)", recorder.stages


def run_real_benchmark(config: RealBenchmarkConfig) -> RealBenchmarkReport:
    """Execute dry projection, local PyArrow Parquet/ZSTD, or Spark Parquet/ZSTD."""
    _ = KeySaltingTransform(key_columns=["entity_id"], salt_buckets=config.salt_buckets)
    start = time.perf_counter()

    if config.mode == "dry":
        total_bytes = TIER_BYTES[config.tier]
        elapsed = round(total_bytes / (512 * 1024**2), 6)
        stages = [
            StageMetrics(
                job_id=f"dry_{config.tier}",
                stage_name="projected_parquet_zstd",
                duration_seconds=elapsed,
                rows_processed=total_bytes // 512,
                bytes_written=total_bytes,
            )
        ]
        rows_processed = total_bytes // 512
        output_bytes = total_bytes
        measured = False
        engine_detail = "synthetic-dry-projection"
    elif config.mode == "local":
        output_bytes, elapsed, engine_detail, stages = _run_local_parquet_zstd(config)
        rows_processed = config.rows
        measured = True
    else:
        output_bytes, elapsed, engine_detail, stages = _run_spark_parquet_zstd(config)
        rows_processed = config.rows
        measured = True

    safe_elapsed = max(elapsed, time.perf_counter() - start, 1e-6)
    throughput_mb_per_sec = round((output_bytes / (1024**2)) / safe_elapsed, 2)

    return RealBenchmarkReport(
        tier=config.tier,
        mode=config.mode,
        measured=measured,
        rows_processed=rows_processed,
        output_bytes=output_bytes,
        elapsed_seconds=round(safe_elapsed, 4),
        throughput_mb_per_sec=throughput_mb_per_sec,
        peak_rss_mb=_peak_rss_mb(),
        engine_detail=engine_detail,
        stages=[asdict(s) for s in stages],
    )


def _report_key(entry: dict[str, Any]) -> tuple[str, str]:
    return (str(entry["tier"]), str(entry["mode"]))


def write_real_reports(
    reports: list[RealBenchmarkReport],
    output_dir: Path,
    *,
    merge_existing: bool = True,
) -> Path:
    """Persist JSON and Markdown reports into a single combined file per format."""
    output_dir.mkdir(parents=True, exist_ok=True)
    json_path = output_dir / "phase8_syn_benchmark.json"
    md_path = output_dir / "phase8_syn_benchmark.md"

    merged: dict[tuple[str, str], dict[str, Any]] = {}
    if merge_existing and json_path.exists():
        existing = json.loads(json_path.read_text(encoding="utf-8"))
        if isinstance(existing, list):
            for item in existing:
                if isinstance(item, dict) and "tier" in item and "mode" in item:
                    merged[_report_key(item)] = item

    for r in reports:
        payload = asdict(r)
        merged[_report_key(payload)] = payload

    ordered = sorted(
        merged.values(),
        key=lambda item: (TIER_ORDER.get(str(item["tier"]), 99), str(item["mode"])),
    )

    json_path.write_text(json.dumps(ordered, indent=2), encoding="utf-8")

    lines = [
        "# Phase 8 Benchmark Report (Measured vs. Projected)",
        "",
        "| Tier | Mode | Measured | Engine | Rows | Output (MB) | Elapsed (s) | MB/s | RSS (MB) |",
        "| --- | --- | :---: | --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for item in ordered:
        out_mb = round(float(item["output_bytes"]) / (1024**2), 2)
        measured_flag = "yes" if item["measured"] else "no"
        lines.append(
            f"| {item['tier']} | {item['mode']} | {measured_flag} | {item['engine_detail']} "
            f"| {item['rows_processed']} | {out_mb} | {item['elapsed_seconds']} "
            f"| {item['throughput_mb_per_sec']} | {item['peak_rss_mb']} |"
        )
    md_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return md_path


def main() -> None:
    parser = argparse.ArgumentParser(description="Run real local/Spark or dry Phase 8 benchmarks.")
    parser.add_argument(
        "--tiers",
        nargs="+",
        choices=["smoke", "10gb", "100gb", "1tb"],
        help="One or more scale tiers to benchmark into a single report.",
    )
    parser.add_argument(
        "--tier",
        choices=["smoke", "10gb", "100gb", "1tb"],
        help="Single scale tier (deprecated alias for --tiers).",
    )
    parser.add_argument("--mode", default="local", choices=["dry", "local", "spark"])
    parser.add_argument("--rows", type=int, default=250_000)
    parser.add_argument("--batch-rows", type=int, default=50_000)
    parser.add_argument("--partitions", type=int, default=8)
    parser.add_argument("--salt-buckets", type=int, default=16)
    parser.add_argument("--output-dir", type=Path, default=Path("artifacts/benchmarks"))
    parser.add_argument(
        "--no-merge",
        action="store_true",
        help="Overwrite existing phase8_syn_benchmark.json instead of merging.",
    )
    args = parser.parse_args()

    tiers: list[ScaleTier] = args.tiers or ([args.tier] if args.tier else ["smoke"])
    reports = [
        run_real_benchmark(
            RealBenchmarkConfig(
                tier=tier,
                mode=args.mode,
                rows=args.rows,
                batch_rows=args.batch_rows,
                partitions=args.partitions,
                salt_buckets=args.salt_buckets,
            )
        )
        for tier in tiers
    ]
    md_path = write_real_reports(reports, args.output_dir, merge_existing=not args.no_merge)
    print(f"Wrote benchmark report to {md_path}")


if __name__ == "__main__":
    main()