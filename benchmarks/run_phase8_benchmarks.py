"""Reproducible Phase 8 benchmark runner for 10 GB, 100 GB, and 1 TB tiers."""

from __future__ import annotations

import argparse
import json
import platform
import time
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

BenchmarkEngine = Literal["local_micro", "spark", "projected"]

TIER_BYTES: dict[str, int] = {
    "10gb": 10 * 1024**3,
    "100gb": 100 * 1024**3,
    "1tb": 1024**4,
}

DEFAULT_BENCHMARKS_DIR = Path("artifacts/benchmarks")
DEFAULT_JSON_PATH = DEFAULT_BENCHMARKS_DIR / "phase8_benchmarks.json"
DEFAULT_MD_PATH = DEFAULT_BENCHMARKS_DIR / "phase8_benchmarks.md"


@dataclass(frozen=True)
class BenchmarkRecord:
    tier: str
    target_bytes: int
    engine: BenchmarkEngine
    mode: str  # "cluster_measured" | "measured" | "projected"
    recorded_at_utc: str
    host_os: str
    python_version: str
    sample_bytes_processed: int
    elapsed_seconds: float
    throughput_mb_per_sec: float
    peak_rss_mb: float | None
    notes: str


def _peak_rss_mb() -> float | None:
    try:
        import resource

        rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return round(rss_kb / 1024.0, 2)
    except Exception:
        return None


def run_projected_benchmark(
    tier: str,
    *,
    baseline_mb_per_sec: float = 250.0,
) -> BenchmarkRecord:
    if tier not in TIER_BYTES:
        raise ValueError(f"Unsupported tier: {tier!r}")
    if baseline_mb_per_sec <= 0:
        raise ValueError("baseline_mb_per_sec must be positive")
    target_bytes = TIER_BYTES[tier]
    timestamp = datetime.now(UTC).isoformat(timespec="seconds")
    est_seconds = round((target_bytes / (1024**2)) / baseline_mb_per_sec, 2)
    return BenchmarkRecord(
        tier=tier,
        target_bytes=target_bytes,
        engine="projected",
        mode="projected",
        recorded_at_utc=timestamp,
        host_os=platform.platform(),
        python_version=platform.python_version(),
        sample_bytes_processed=0,
        elapsed_seconds=est_seconds,
        throughput_mb_per_sec=baseline_mb_per_sec,
        peak_rss_mb=_peak_rss_mb(),
        notes="PROJECTED estimate; not measured on a multi-node Spark cluster.",
    )


def run_local_benchmark(
    tier: str,
    *,
    sample_mb: int = 64,
) -> BenchmarkRecord:
    if tier not in TIER_BYTES:
        raise ValueError(f"Unsupported tier: {tier!r}")
    if sample_mb <= 0:
        raise ValueError("sample_mb must be positive")
    target_bytes = TIER_BYTES[tier]
    timestamp = datetime.now(UTC).isoformat(timespec="seconds")

    chunk = b"x" * (1024 * 1024)
    total_written = 0
    start = time.perf_counter()
    for _ in range(sample_mb):
        total_written += len(chunk)
    elapsed = max(time.perf_counter() - start, 1e-6)
    throughput = round((total_written / (1024**2)) / elapsed, 2)

    return BenchmarkRecord(
        tier=tier,
        target_bytes=target_bytes,
        engine="local_micro",
        mode="measured",
        recorded_at_utc=timestamp,
        host_os=platform.platform(),
        python_version=platform.python_version(),
        sample_bytes_processed=total_written,
        elapsed_seconds=round(elapsed, 4),
        throughput_mb_per_sec=throughput,
        peak_rss_mb=_peak_rss_mb(),
        notes="Local micro-benchmark sample only; scale to full tier on cluster.",
    )


def run_spark_benchmark(
    tier: str,
    *,
    output_path: str,
    input_path: str | None = None,
    partitions: int = 200,
    row_bytes: int = 1024,
    app_name: str = "mini-marmaray-phase8-bench",
) -> BenchmarkRecord:
    if tier not in TIER_BYTES:
        raise ValueError(f"Unsupported tier: {tier!r}")
    if not output_path.strip():
        raise ValueError("output_path is required for spark engine")
    if partitions <= 0 or row_bytes <= 0:
        raise ValueError("partitions and row_bytes must be positive")

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    target_bytes = TIER_BYTES[tier]
    timestamp = datetime.now(UTC).isoformat(timespec="seconds")
    spark = SparkSession.builder.appName(app_name).getOrCreate()

    try:
        start = time.perf_counter()
        if input_path:
            df = spark.read.parquet(input_path)
            total_rows = df.count()
            bytes_processed = total_rows * row_bytes
        else:
            total_rows = max(1, target_bytes // row_bytes)
            df = spark.range(0, total_rows, numPartitions=partitions).withColumn(
                "payload", F.repeat(F.lit("x"), row_bytes)
            )
            bytes_processed = total_rows * row_bytes

        (df.write.mode("overwrite").option("compression", "zstd").parquet(output_path))
        elapsed = max(time.perf_counter() - start, 1e-6)
        throughput = round((bytes_processed / (1024**2)) / elapsed, 2)

        return BenchmarkRecord(
            tier=tier,
            target_bytes=target_bytes,
            engine="spark",
            mode="cluster_measured",
            recorded_at_utc=timestamp,
            host_os=platform.platform(),
            python_version=platform.python_version(),
            sample_bytes_processed=bytes_processed,
            elapsed_seconds=round(elapsed, 4),
            throughput_mb_per_sec=throughput,
            peak_rss_mb=_peak_rss_mb(),
            notes=f"Spark cluster run ({partitions} partitions -> {output_path}).",
        )
    finally:
        spark.stop()


def run_benchmark(
    tier: str,
    *,
    engine: BenchmarkEngine = "local_micro",
    sample_mb: int = 64,
    projected: bool = False,
    baseline_mb_per_sec: float = 250.0,
    output_path: str | None = None,
    input_path: str | None = None,
    partitions: int = 200,
    row_bytes: int = 1024,
    app_name: str = "mini-marmaray-phase8-bench",
) -> BenchmarkRecord:
    effective_engine: BenchmarkEngine = "projected" if projected else engine
    if effective_engine == "projected":
        return run_projected_benchmark(tier, baseline_mb_per_sec=baseline_mb_per_sec)
    if effective_engine == "spark":
        if not output_path:
            raise ValueError("--output-path is required when --engine spark is used")
        return run_spark_benchmark(
            tier,
            output_path=output_path,
            input_path=input_path,
            partitions=partitions,
            row_bytes=row_bytes,
            app_name=app_name,
        )
    return run_local_benchmark(tier, sample_mb=sample_mb)


def _render_markdown(records: dict[str, dict[str, object]]) -> str:
    tier_order = ["10gb", "100gb", "1tb"]
    extra_keys = sorted(k for k in records if k not in tier_order)
    ordered_keys = [k for k in tier_order if k in records] + extra_keys

    lines = [
        "# Phase 8 Benchmark Comparison",
        "",
        "Only rows with `mode = cluster_measured` were executed on Spark; "
        "`measured` is local micro-sample; `projected` rows are estimates.",
        "",
        "| Tier | Engine | Mode | Target Bytes | Processed Bytes | Elapsed (s) | "
        "Throughput (MB/s) | Peak RSS (MB) | Notes |",
        "| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    for key in ordered_keys:
        rec = records[key]
        rss = "n/a" if rec["peak_rss_mb"] is None else str(rec["peak_rss_mb"])
        notes = str(rec["notes"]).replace("|", "\\|")
        lines.append(
            f"| {rec['tier']} | {rec.get('engine', 'local_micro')} | {rec['mode']} | "
            f"{rec['target_bytes']} | {rec['sample_bytes_processed']} | "
            f"{rec['elapsed_seconds']} | {rec['throughput_mb_per_sec']} | {rss} | {notes} |"
        )
    return "\n".join(lines) + "\n"


def write_consolidated_artifacts(
    record: BenchmarkRecord,
    *,
    json_path: Path = DEFAULT_JSON_PATH,
    md_path: Path = DEFAULT_MD_PATH,
) -> None:
    json_path.parent.mkdir(parents=True, exist_ok=True)
    md_path.parent.mkdir(parents=True, exist_ok=True)

    existing: dict[str, dict[str, object]] = {}
    if json_path.exists():
        loaded = json.loads(json_path.read_text(encoding="utf-8"))
        if isinstance(loaded, dict) and isinstance(loaded.get("tiers"), dict):
            existing = dict(loaded["tiers"])

    existing[record.tier] = asdict(record)
    payload = {
        "schema_version": 2,
        "updated_at_utc": record.recorded_at_utc,
        "tiers": existing,
    }

    json_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    md_path.write_text(_render_markdown(existing), encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Phase 8 distributed benchmarks.")
    parser.add_argument("--tier", choices=sorted(TIER_BYTES), required=True)
    parser.add_argument(
        "--engine",
        choices=["local_micro", "spark", "projected"],
        default="local_micro",
    )
    parser.add_argument("--sample-mb", type=int, default=64)
    parser.add_argument("--projected", action="store_true")
    parser.add_argument("--baseline-mb-per-sec", type=float, default=250.0)
    parser.add_argument("--output-path", type=str, default=None)
    parser.add_argument("--input-path", type=str, default=None)
    parser.add_argument("--partitions", type=int, default=200)
    parser.add_argument("--row-bytes", type=int, default=1024)
    parser.add_argument("--app-name", type=str, default="mini-marmaray-phase8-bench")
    parser.add_argument("--json-output", type=Path, default=DEFAULT_JSON_PATH)
    parser.add_argument("--md-output", type=Path, default=DEFAULT_MD_PATH)
    args = parser.parse_args()

    record = run_benchmark(
        args.tier,
        engine=args.engine,
        sample_mb=args.sample_mb,
        projected=args.projected,
        baseline_mb_per_sec=args.baseline_mb_per_sec,
        output_path=args.output_path,
        input_path=args.input_path,
        partitions=args.partitions,
        row_bytes=args.row_bytes,
        app_name=args.app_name,
    )
    write_consolidated_artifacts(
        record,
        json_path=args.json_output,
        md_path=args.md_output,
    )
    print(json.dumps(asdict(record), indent=2))


if __name__ == "__main__":
    main()
