"""Dry-run 10 GB / 100 GB / 1 TB projection runner for Spark benchmark reporting."""

from __future__ import annotations

import argparse
import json
import resource
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Literal

ScaleTier = Literal["smoke", "10gb", "100gb", "1tb"]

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
class SparkDryReport:
    """Projected Spark benchmark entry (never measured on a JVM)."""

    tier: ScaleTier
    mode: str
    measured: bool
    master: str
    rows_processed: int
    output_bytes: int
    elapsed_seconds: float
    throughput_mb_per_sec: float
    peak_rss_mb: float
    note: str


def _peak_rss_mb() -> float:
    rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return round(rss_kb / 1024.0, 2)


def project_spark_tier(
    tier: ScaleTier,
    *,
    assumed_mb_per_sec: float = 512.0,
    row_size_bytes: int = 512,
    master: str = "local[*]",
) -> SparkDryReport:
    total_bytes = TIER_BYTES[tier]
    elapsed = round((total_bytes / (1024**2)) / assumed_mb_per_sec, 4)
    return SparkDryReport(
        tier=tier,
        mode="spark-dry",
        measured=False,
        master=master,
        rows_processed=total_bytes // row_size_bytes,
        output_bytes=total_bytes,
        elapsed_seconds=elapsed,
        throughput_mb_per_sec=assumed_mb_per_sec,
        peak_rss_mb=_peak_rss_mb(),
        note="projected-only; no Spark JVM or disk I/O executed",
    )


def write_combined_spark_report(
    dry_reports: list[SparkDryReport],
    output_dir: Path,
) -> Path:
    """Merge existing phase8_spark_benchmark.json (e.g. smoke) with dry projections."""
    output_dir.mkdir(parents=True, exist_ok=True)
    json_path = output_dir / "phase8_spark_benchmark.json"
    md_path = output_dir / "phase8_spark_benchmark.md"

    merged: dict[tuple[str, str], dict[str, object]] = {}
    if json_path.exists():
        existing = json.loads(json_path.read_text(encoding="utf-8"))
        if isinstance(existing, list):
            for row in existing:
                if isinstance(row, dict) and "tier" in row and "mode" in row:
                    merged[(str(row["tier"]), str(row["mode"]))] = row

    for rep in dry_reports:
        payload = asdict(rep)
        merged[(rep.tier, rep.mode)] = payload

    ordered = sorted(
        merged.values(),
        key=lambda r: (TIER_ORDER.get(str(r["tier"]), 99), str(r["mode"])),
    )
    json_path.write_text(json.dumps(ordered, indent=2) + "\n", encoding="utf-8")

    lines = [
        "# Phase 8 Spark Benchmark Report",
        "",
        "| Tier | Mode | Measured | Master | Rows | Output (MB) | Elapsed (s) | MB/s | RSS (MB) |",
        "| --- | --- | :---: | --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for r in ordered:
        out_mb = round(float(r["output_bytes"]) / (1024**2), 2)
        measured_flag = "yes" if r["measured"] else "no"
        lines.append(
            f"| {r['tier']} | {r['mode']} | {measured_flag} | {r['master']} "
            f"| {r['rows_processed']} | {out_mb} | {r['elapsed_seconds']} "
            f"| {r['throughput_mb_per_sec']} | {r['peak_rss_mb']} |"
        )
    md_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return md_path


def main() -> None:
    parser = argparse.ArgumentParser(description="Append dry 10GB/100GB/1TB Spark projections.")
    parser.add_argument(
        "--tiers",
        nargs="+",
        default=["10gb", "100gb", "1tb"],
        choices=["smoke", "10gb", "100gb", "1tb"],
    )
    parser.add_argument("--assumed-mb-per-sec", type=float, default=512.0)
    parser.add_argument("--output-dir", type=Path, default=Path("artifacts/benchmarks"))
    args = parser.parse_args()

    reports = [
        project_spark_tier(tier, assumed_mb_per_sec=args.assumed_mb_per_sec)
        for tier in args.tiers
    ]
    md_path = write_combined_spark_report(reports, args.output_dir)
    print(f"Updated Spark report at {md_path}")


if __name__ == "__main__":
    main()