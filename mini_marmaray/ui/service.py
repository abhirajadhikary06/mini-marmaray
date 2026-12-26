"""Backend helpers for the local mini-marmaray Web UI."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from mini_marmaray.cli import _build_pipeline
from mini_marmaray.common.distributed import LocalAtomicFileStateStore, PartitionCheckpointManager
from mini_marmaray.config import PipelineConfig, load_pipeline_config


@dataclass(frozen=True)
class ConfigSummary:
    file: str
    job_id: str
    engine: str
    transform_count: int
    has_dlq: bool
    has_sink: bool
    checkpoint_dir: str | None


def discover_configs(config_dir: Path) -> list[ConfigSummary]:
    """Load all YAML pipeline configs in a directory, skipping invalid files with errors."""
    if not config_dir.exists():
        return []
    summaries: list[ConfigSummary] = []
    for path in sorted(config_dir.glob("*.y*ml")):
        cfg: PipelineConfig = load_pipeline_config(path)
        summaries.append(
            ConfigSummary(
                file=path.name,
                job_id=cfg.job_id,
                engine=cfg.engine,
                transform_count=len(cfg.transforms),
                has_dlq=cfg.dlq is not None,
                has_sink=cfg.sink is not None,
                checkpoint_dir=cfg.checkpoint_dir,
            )
        )
    return summaries


def read_checkpoint(checkpoint_dir: Path, job_id: str) -> dict[str, Any]:
    """Read atomic CAS checkpoint state for a job."""
    mgr = PartitionCheckpointManager(LocalAtomicFileStateStore(checkpoint_dir))
    cp = mgr.load(job_id)
    return {
        "job_id": job_id,
        "version": cp.version,
        "offsets": dict(cp.offsets),
    }


def validate_config_file(config_path: Path) -> dict[str, Any]:
    """Validate a YAML config and return a serializable summary."""
    cfg = load_pipeline_config(config_path)
    pipeline = _build_pipeline(cfg)
    return {
        "valid": True,
        "job_id": cfg.job_id,
        "engine": cfg.engine,
        "transforms": len(pipeline._transforms),
        "sink": asdict(cfg.sink) if cfg.sink else None,
    }
