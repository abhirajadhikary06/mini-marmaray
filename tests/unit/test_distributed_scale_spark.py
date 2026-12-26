"""Tests for the sequential Spark scale benchmark runner."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Literal

import pytest

from benchmarks import distributed_scale_spark as benchmark


@pytest.mark.parametrize(
    ("tier", "target_bytes"),
    [
        ("10gb", 10 * 1024**3),
        ("100gb", 100 * 1024**3),
        ("1tb", 1024**4),
    ],
)
def test_scale_tier_rows_match_target_payload_size(
    tier: Literal["10gb", "100gb", "1tb"],
    target_bytes: int,
) -> None:
    config = benchmark.SparkBenchmarkConfig(tier=tier, row_bytes=1024)

    rows = benchmark._rows_to_process(config)

    assert rows * config.row_bytes >= target_bytes
    assert (rows - 1) * config.row_bytes < target_bytes


def test_smoke_tier_keeps_small_default_row_count() -> None:
    config = benchmark.SparkBenchmarkConfig(tier="smoke")

    assert benchmark._rows_to_process(config) == benchmark.DEFAULT_SMOKE_ROWS


def test_reports_merge_sequential_tiers_into_one_comparison(tmp_path: Path) -> None:
    def report(tier: Literal["10gb", "100gb", "1tb"]) -> benchmark.SparkBenchmarkReport:
        return benchmark.SparkBenchmarkReport(
            tier=tier,
            mode="spark",
            measured=True,
            master="local[*]",
            target_bytes=benchmark.TIER_BYTES[tier],
            row_bytes=1024,
            rows_processed=10,
            logical_bytes_processed=10_240,
            output_bytes=512,
            elapsed_seconds=1.0,
            throughput_mb_per_sec=0.5,
            logical_throughput_mb_per_sec=10.0,
            peak_rss_mb=50.0,
            applied_runtime_conf={},
            skipped_static_conf=[],
            stages=[],
        )

    benchmark.write_spark_report(report("100gb"), tmp_path)
    markdown_path = benchmark.write_spark_report(report("10gb"), tmp_path)
    benchmark.write_spark_report(report("1tb"), tmp_path)

    records = json.loads((tmp_path / "phase8_spark_benchmark.json").read_text(encoding="utf-8"))
    assert [item["tier"] for item in records] == ["10gb", "100gb", "1tb"]
    markdown = markdown_path.read_text(encoding="utf-8")
    assert all(f"| {tier} |" in markdown for tier in ("10gb", "100gb", "1tb"))


def test_main_runs_requested_tiers_in_order_and_records_each(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    seen_tiers: list[benchmark.ScaleTier] = []

    def fake_run(config: benchmark.SparkBenchmarkConfig) -> benchmark.SparkBenchmarkReport:
        seen_tiers.append(config.tier)
        rows = benchmark._rows_to_process(config)
        logical_bytes = rows * config.row_bytes
        return benchmark.SparkBenchmarkReport(
            tier=config.tier,
            mode="spark",
            measured=True,
            master=config.master,
            target_bytes=benchmark.TIER_BYTES[config.tier],
            row_bytes=config.row_bytes,
            rows_processed=rows,
            logical_bytes_processed=logical_bytes,
            output_bytes=logical_bytes // 2,
            elapsed_seconds=1.0,
            throughput_mb_per_sec=10.0,
            logical_throughput_mb_per_sec=20.0,
            peak_rss_mb=50.0,
            applied_runtime_conf={},
            skipped_static_conf=[],
            stages=[],
        )

    monkeypatch.setattr(benchmark, "run_spark_benchmark", fake_run)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "distributed_scale_spark.py",
            "--tiers",
            "10gb",
            "100gb",
            "1tb",
            "--output-dir",
            str(tmp_path),
        ],
    )

    benchmark.main()

    assert seen_tiers == ["10gb", "100gb", "1tb"]
    records = json.loads((tmp_path / "phase8_spark_benchmark.json").read_text(encoding="utf-8"))
    assert [item["tier"] for item in records] == ["10gb", "100gb", "1tb"]
