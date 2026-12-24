"""Reproducible 10 GB -> 100 GB -> 1 TB benchmark runner for Phase 8."""

from __future__ import annotations

import argparse
import json
import resource
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Literal

from mini_marmaray.common.distributed import (
    DistributedMetricsRecorder,
    KeySaltingTransform,
    SparkTuningConfig,
    StageMetrics,
)

ScaleTier = Literal["10gb", "100gb", "1tb"]

TIER_BYTES: dict[ScaleTier, int] = {
    "10gb": 10 * 1024**3,
    "100gb": 100 * 1024**3,
    "1tb": 1024 * 1024**3,
}


@dataclass(frozen=True)
class BenchmarkRunConfig:
    """Parameters for a single scale-tier benchmark run."""

    tier: ScaleTier
    row_size_bytes: int = 512
    partitions: int = 200
    salt_buckets: int = 16
    mode: Literal["dry", "spark"] = "dry"

    @property
    def total_rows(self) -> int:
        return TIER_BYTES[self.tier] // self.row_size_bytes


@dataclass(frozen=True)
class BenchmarkReport:
    """Captured telemetry for one benchmark tier."""

    tier: ScaleTier
    mode: str
    total_bytes: int
    total_rows: int
    partitions: int
    salt_buckets: int
    elapsed_seconds: float
    throughput_mb_per_sec: float
    peak_rss_mb: float
    spark_conf: dict[str, str]
    stages: list[dict[str, object]]


def _peak_rss_mb() -> float:
    rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return round(rss_kb / 1024.0, 2)


def run_benchmark(config: BenchmarkRunConfig) -> BenchmarkReport:
    """Execute a benchmark tier.

    ``mode="dry"`` models stage execution and records telemetry without starting a JVM.
    ``mode="spark"`` is the hook where you attach a real SparkSession/DataFrame pipeline.
    """
    tuning = SparkTuningConfig(
        shuffle_partitions=max(config.partitions, 200),
        skew_join_enabled=True,
    )
    _ = KeySaltingTransform(key_columns=["entity_id"], salt_buckets=config.salt_buckets)
    recorder = DistributedMetricsRecorder(job_id=f"bench_{config.tier}")

    start = time.perf_counter()
    if config.mode == "dry":
        # Deterministic lightweight simulation for CI/Codespaces verification.
        simulated_seconds = round(TIER_BYTES[config.tier] / (512 * 1024**2), 6)
        recorder.record_stage(
            StageMetrics(
                job_id=f"bench_{config.tier}",
                stage_name="read_and_salt",
                duration_seconds=simulated_seconds * 0.25,
                rows_processed=config.total_rows,
                bytes_written=TIER_BYTES[config.tier],
            )
        )
        recorder.record_stage(
            StageMetrics(
                job_id=f"bench_{config.tier}",
                stage_name="shuffle_and_write_parquet_zstd",
                duration_seconds=simulated_seconds * 0.75,
                rows_processed=config.total_rows,
                bytes_written=TIER_BYTES[config.tier],
            )
        )
        elapsed = max(simulated_seconds, time.perf_counter() - start)
    else:
        raise NotImplementedError(
            "Attach your SparkSession read/transform/write benchmark in mode='spark'."
        )

    total_bytes = TIER_BYTES[config.tier]
    throughput_mb_per_sec = round((total_bytes / (1024**2)) / elapsed, 2)

    return BenchmarkReport(
        tier=config.tier,
        mode=config.mode,
        total_bytes=total_bytes,
        total_rows=config.total_rows,
        partitions=config.partitions,
        salt_buckets=config.salt_buckets,
        elapsed_seconds=round(elapsed, 4),
        throughput_mb_per_sec=throughput_mb_per_sec,
        peak_rss_mb=_peak_rss_mb(),
        spark_conf=tuning.to_spark_conf(),
        stages=[asdict(s) for s in recorder.stages],
    )


def write_reports(reports: list[BenchmarkReport], output_dir: Path) -> Path:
    """Write JSON artifacts and a Markdown summary table."""
    output_dir.mkdir(parents=True, exist_ok=True)
    json_path = output_dir / "phase8_benchmark.json"
    json_path.write_text(json.dumps([asdict(r) for r in reports], indent=2), encoding="utf-8")

    md_lines = [
        "# Phase 8 Scale Benchmark Report",
        "",
        "| Tier | Mode | Rows | Elapsed (s) | Throughput (MB/s) | Peak RSS (MB) |",
        "| --- | --- | ---: | ---: | ---: | ---: |",
    ]
    for r in reports:
        md_lines.append(
            f"| {r.tier} | {r.mode} | {r.total_rows} | {r.elapsed_seconds} "
            f"| {r.throughput_mb_per_sec} | {r.peak_rss_mb} |"
        )
    md_path = output_dir / "phase8_benchmark.md"
    md_path.write_text("\n".join(md_lines) + "\n", encoding="utf-8")
    return md_path


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Phase 8 10GB -> 100GB -> 1TB benchmarks.")
    parser.add_argument(
        "--tiers",
        nargs="+",
        default=["10gb", "100gb", "1tb"],
        choices=["10gb", "100gb", "1tb"],
    )
    parser.add_argument("--mode", default="dry", choices=["dry", "spark"])
    parser.add_argument("--output-dir", type=Path, default=Path("artifacts/benchmarks"))
    args = parser.parse_args()

    reports = [
        run_benchmark(BenchmarkRunConfig(tier=tier, mode=args.mode))
        for tier in args.tiers
    ]
    md_path = write_reports(reports, args.output_dir)
    print(f"Wrote benchmark summary to {md_path}")


if __name__ == "__main__":
    main()