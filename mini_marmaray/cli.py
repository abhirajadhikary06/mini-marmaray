"""Command-line interface for mini-marmaray."""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict
from pathlib import Path

from mini_marmaray.common.distributed import LocalAtomicFileStateStore, PartitionCheckpointManager
from mini_marmaray.config import PipelineConfig, load_pipeline_config
from mini_marmaray.sdk import DistributedPipeline


def _build_pipeline(cfg: PipelineConfig) -> DistributedPipeline:
    pipeline = DistributedPipeline(cfg.job_id, checkpoint_dir=cfg.checkpoint_dir)
    for step in cfg.transforms:
        if step.type == "select":
            pipeline.select(step.columns)
        elif step.type == "rename":
            pipeline.rename(step.mapping)
        elif step.type == "filter":
            pipeline.filter(step.condition)
    if cfg.dlq is not None:
        pipeline.with_dlq(cfg.dlq.valid_condition, error_reason=cfg.dlq.error_reason)
    if cfg.sink is not None:
        pipeline.with_lakehouse_sink(
            cfg.sink.table_path,
            table_format=cfg.sink.table_format,
            write_mode=cfg.sink.write_mode,
            primary_key_columns=cfg.sink.primary_key_columns,
            partition_by=cfg.sink.partition_by,
        )
    return pipeline


def _cmd_validate(args: argparse.Namespace) -> int:
    cfg = load_pipeline_config(args.config)
    print(json.dumps({"valid": True, "job_id": cfg.job_id, "engine": cfg.engine}, indent=2))
    return 0


def _cmd_run(args: argparse.Namespace) -> int:
    cfg = load_pipeline_config(args.config)
    pipeline = _build_pipeline(cfg)
    if cfg.source is None:
        raise ValueError("source.path must be set in the YAML config to run the pipeline")

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName(cfg.job_id).getOrCreate()
    try:
        df = spark.read.format(cfg.source.format).load(cfg.source.path)
        result = pipeline.run_dataframe(
            df,
            partition=cfg.partition,
            offset=cfg.offset,
            dry_run=args.dry_run,
        )
        print(json.dumps(asdict(result), indent=2))
        return 0 if result.status == "succeeded" else 1
    finally:
        spark.stop()


def _cmd_status(args: argparse.Namespace) -> int:
    mgr = PartitionCheckpointManager(LocalAtomicFileStateStore(Path(args.checkpoint_dir)))
    cp = mgr.load(args.job_id)
    print(
        json.dumps(
            {
                "job_id": args.job_id,
                "version": cp.version,
                "offsets": dict(cp.offsets),
            },
            indent=2,
        )
    )
    return 0


def _cmd_ui(args: argparse.Namespace) -> int:
    try:
        import uvicorn
    except ImportError as exc:
        raise RuntimeError(
            "UI dependencies are not installed. Install with: pip install 'mini-marmaray[ui]'"
        ) from exc

    from mini_marmaray.ui.app import create_app

    app = create_app(
        config_dir=Path(args.config_dir),
        checkpoint_dir=Path(args.checkpoint_dir),
    )
    uvicorn.run(app, host=args.host, port=args.port)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="marmaray", description="mini-marmaray CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    p_val = sub.add_parser("validate", help="Validate a YAML pipeline config")
    p_val.add_argument("config", type=Path)
    p_val.set_defaults(func=_cmd_validate)

    p_run = sub.add_parser("run", help="Run a pipeline from a YAML config")
    p_run.add_argument("config", type=Path)
    p_run.add_argument("--dry-run", action="store_true")
    p_run.set_defaults(func=_cmd_run)

    p_status = sub.add_parser("status", help="Inspect saved checkpoint state")
    p_status.add_argument("--job-id", required=True)
    p_status.add_argument("--checkpoint-dir", default=".marmaray/checkpoints")
    p_status.set_defaults(func=_cmd_status)

    p_ui = sub.add_parser("ui", help="Launch local Web UI (requires [ui] extra)")
    p_ui.add_argument("--host", default="127.0.0.1")
    p_ui.add_argument("--port", type=int, default=8080)
    p_ui.add_argument("--config-dir", default="examples")
    p_ui.add_argument("--checkpoint-dir", default=".marmaray/checkpoints")
    p_ui.set_defaults(func=_cmd_ui)

    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
