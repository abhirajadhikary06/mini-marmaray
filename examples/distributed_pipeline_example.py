"""End-to-end distributed pipeline example for mini-marmaray.

Demonstrates:
- Input batch creation (PySpark DataFrame when available, or lightweight fallback)
- Lazy transforms via TransformPipeline
- DLQ routing via DLQPolicy and QuarantineRouter
- Lakehouse sink configuration via make_lakehouse_config and DistributedLakehouseSink
- Atomic CAS checkpoints via LocalAtomicFileStateStore and PartitionCheckpointManager
- Stage/partition metrics via DistributedMetricsRecorder
"""

from __future__ import annotations

import argparse
import tempfile
from pathlib import Path
from typing import Any, TypedDict

from mini_marmaray.common.distributed import (
    DistributedLakehouseSink,
    DistributedMetricsRecorder,
    DLQPolicy,
    FilterExprTransform,
    LocalAtomicFileStateStore,
    PartitionCheckpointManager,
    PartitionMetrics,
    QuarantineRouter,
    RenameColumnsTransform,
    SelectColumnsTransform,
    TransformPipeline,
    make_lakehouse_config,
)


class _SampleRecord(TypedDict):
    id: int | None
    customer_name: str
    amount: float | None
    dt: str
    offset: int


def _try_build_spark_dataframe() -> tuple[Any, Any] | None:
    try:
        from pyspark.sql import SparkSession
    except ImportError:
        return None

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("mini-marmaray-distributed-example")
        .getOrCreate()
    )
    rows = [
        (1, "alice", 120.0, "2026-12-26", 101),
        (2, "bob", -10.0, "2026-12-26", 102),  # invalid amount -> DLQ
        (None, "charlie", 50.0, "2026-12-26", 103),  # null id -> DLQ
        (3, "dana", 300.0, "2026-12-26", 104),
    ]
    df = spark.createDataFrame(rows, ["id", "raw_name", "amount", "dt", "offset"])
    return spark, df


def run_example(work_dir: Path, *, dry_run_sink: bool = True) -> dict[str, Any]:
    work_dir.mkdir(parents=True, exist_ok=True)
    job_id = "orders_distributed_example"

    recorder = DistributedMetricsRecorder(job_id=job_id)
    store = LocalAtomicFileStateStore(work_dir / "checkpoints")
    checkpoints = PartitionCheckpointManager(store)

    dlq_policy = DLQPolicy(
        valid_condition="id IS NOT NULL AND amount > 0",
        error_reason="invalid_order_record",
    )
    router = QuarantineRouter(dlq_policy)

    pipeline = TransformPipeline(
        [
            RenameColumnsTransform({"raw_name": "customer_name"}),
            SelectColumnsTransform(["id", "customer_name", "amount", "dt", "offset"]),
            FilterExprTransform("amount IS NOT NULL"),
        ]
    )

    lakehouse_cfg = make_lakehouse_config(
        table_path=str(work_dir / "lakehouse" / "orders"),
        table_format="delta",
        write_mode="merge",
        primary_key_columns=("id",),
        partition_by=("dt",),
    )
    _ = DistributedLakehouseSink(lakehouse_cfg)

    spark_bundle = _try_build_spark_dataframe()
    spark = spark_bundle[0] if spark_bundle else None

    try:
        with recorder.stage_timer("transform_and_route") as stage:
            if spark_bundle is not None:
                _, raw_df = spark_bundle
                transformed_df = pipeline.transform(raw_df)
                routed = router.split(transformed_df)
                valid_df = routed.valid
                dlq_df = routed.quarantined
                valid_count = valid_df.count()
                dlq_count = dlq_df.count()
                stage.rows_processed = valid_count + dlq_count
                stage.rows_quarantined = dlq_count
                if not dry_run_sink:
                    valid_df.write.mode("overwrite").parquet(str(work_dir / "out_valid"))
                    dlq_df.write.mode("overwrite").parquet(str(work_dir / "out_dlq"))
            else:
                # Fallback when pyspark is not installed in the local environment.
                sample: list[_SampleRecord] = [
                    {
                        "id": 1,
                        "customer_name": "alice",
                        "amount": 120.0,
                        "dt": "2026-12-26",
                        "offset": 101,
                    },
                    {
                        "id": 2,
                        "customer_name": "bob",
                        "amount": -10.0,
                        "dt": "2026-12-26",
                        "offset": 102,
                    },
                    {
                        "id": None,
                        "customer_name": "charlie",
                        "amount": 50.0,
                        "dt": "2026-12-26",
                        "offset": 103,
                    },
                    {
                        "id": 3,
                        "customer_name": "dana",
                        "amount": 300.0,
                        "dt": "2026-12-26",
                        "offset": 104,
                    },
                ]
                valid_rows = [
                    record
                    for record in sample
                    if record["id"] is not None
                    and record["amount"] is not None
                    and record["amount"] > 0
                ]
                dlq_rows = [r for r in sample if r not in valid_rows]
                valid_count = len(valid_rows)
                dlq_count = len(dlq_rows)
                stage.rows_processed = len(sample)
                stage.rows_quarantined = dlq_count

        current_cp = checkpoints.load(job_id)
        updated_cp = checkpoints.commit_partition(
            job_id=job_id,
            partition="orders:0",
            offset=104,
            expected_version=current_cp.version,
        )

        recorder.record_partition(
            PartitionMetrics(
                job_id=job_id,
                partition="orders:0",
                offset=updated_cp.offsets["orders:0"],
                lag_records=0,
                processing_ms=12.5,
            )
        )

        return {
            "engine": "pyspark" if spark_bundle is not None else "fallback",
            "valid_count": valid_count,
            "dlq_count": dlq_count,
            "checkpoint_version": updated_cp.version,
            "checkpoint_offsets": updated_cp.offsets,
            "prometheus_preview": recorder.export_prometheus().splitlines()[:6],
        }
    finally:
        if spark is not None:
            spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run end-to-end distributed pipeline example.")
    parser.add_argument(
        "--work-dir",
        type=Path,
        default=Path(tempfile.mkdtemp(prefix="marmaray_dist_example_")),
    )
    parser.add_argument("--write-parquet", action="store_true")
    args = parser.parse_args()

    summary = run_example(args.work_dir, dry_run_sink=not args.write_parquet)
    print(f"Work dir: {args.work_dir}")
    for key, value in summary.items():
        print(f"{key}: {value}")


if __name__ == "__main__":
    main()
