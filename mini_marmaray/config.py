"""YAML pipeline configuration loader and validator."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

import yaml

EngineType = Literal["local", "spark"]
TableFormat = Literal["delta", "iceberg", "hudi"]
WriteMode = Literal["append", "overwrite", "merge"]


@dataclass(frozen=True)
class SourceConfig:
    path: str
    format: str = "parquet"


@dataclass(frozen=True)
class SinkConfig:
    table_path: str
    table_format: TableFormat = "delta"
    write_mode: WriteMode = "append"
    primary_key_columns: tuple[str, ...] = ()
    partition_by: tuple[str, ...] = ()


@dataclass(frozen=True)
class DLQConfig:
    valid_condition: str
    error_reason: str = "validation_failed"


@dataclass(frozen=True)
class TransformStep:
    type: Literal["select", "rename", "filter"]
    columns: tuple[str, ...] = ()
    mapping: dict[str, str] = field(default_factory=dict)
    condition: str = ""


@dataclass(frozen=True)
class PipelineConfig:
    job_id: str
    engine: EngineType = "spark"
    source: SourceConfig | None = None
    transforms: tuple[TransformStep, ...] = ()
    dlq: DLQConfig | None = None
    sink: SinkConfig | None = None
    checkpoint_dir: str | None = None
    partition: str | None = None
    offset: int | None = None


def _parse_transforms(raw: Any) -> tuple[TransformStep, ...]:
    if not raw:
        return ()
    if not isinstance(raw, list):
        raise ValueError("transforms must be a list")
    steps: list[TransformStep] = []
    for item in raw:
        if not isinstance(item, dict) or "type" not in item:
            raise ValueError("Each transform step must be a mapping with a 'type' key")
        t_type = item["type"]
        if t_type == "select":
            steps.append(TransformStep(type="select", columns=tuple(item.get("columns", []))))
        elif t_type == "rename":
            steps.append(TransformStep(type="rename", mapping=dict(item.get("mapping", {}))))
        elif t_type == "filter":
            cond = str(item.get("condition", "")).strip()
            if not cond:
                raise ValueError("filter transform requires a non-empty 'condition'")
            steps.append(TransformStep(type="filter", condition=cond))
        else:
            raise ValueError(f"Unsupported transform type: {t_type!r}")
    return tuple(steps)


def load_pipeline_config(path: str | Path) -> PipelineConfig:
    """Load and validate a YAML pipeline config file."""
    cfg_path = Path(path)
    if not cfg_path.exists():
        raise FileNotFoundError(f"Config file not found: {cfg_path}")

    raw = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("Pipeline config root must be a YAML mapping")

    job_id = str(raw.get("job_id", "")).strip()
    if not job_id:
        raise ValueError("job_id is required and must be non-empty")

    engine = raw.get("engine", "spark")
    if engine not in ("local", "spark"):
        raise ValueError(f"Unsupported engine: {engine!r}")

    source: SourceConfig | None = None
    if isinstance(raw.get("source"), dict):
        src_path = str(raw["source"].get("path", "")).strip()
        if not src_path:
            raise ValueError("source.path is required")
        source = SourceConfig(path=src_path, format=str(raw["source"].get("format", "parquet")))

    dlq: DLQConfig | None = None
    if isinstance(raw.get("dlq"), dict):
        cond = str(raw["dlq"].get("valid_condition", "")).strip()
        if not cond:
            raise ValueError("dlq.valid_condition is required")
        dlq = DLQConfig(
            valid_condition=cond,
            error_reason=str(raw["dlq"].get("error_reason", "validation_failed")),
        )

    sink: SinkConfig | None = None
    if isinstance(raw.get("sink"), dict):
        s_raw = raw["sink"]
        table_path = str(s_raw.get("table_path", "")).strip()
        if not table_path:
            raise ValueError("sink.table_path is required")
        table_format = s_raw.get("table_format", "delta")
        if table_format not in ("delta", "iceberg", "hudi"):
            raise ValueError(f"Unsupported sink.table_format: {table_format!r}")
        write_mode = s_raw.get("write_mode", "append")
        if write_mode not in ("append", "overwrite", "merge"):
            raise ValueError(f"Unsupported sink.write_mode: {write_mode!r}")
        sink = SinkConfig(
            table_path=table_path,
            table_format=table_format,
            write_mode=write_mode,
            primary_key_columns=tuple(s_raw.get("primary_key_columns", ())),
            partition_by=tuple(s_raw.get("partition_by", ())),
        )

    cp_dir = raw.get("checkpoint_dir")
    return PipelineConfig(
        job_id=job_id,
        engine=engine,
        source=source,
        transforms=_parse_transforms(raw.get("transforms")),
        dlq=dlq,
        sink=sink,
        checkpoint_dir=str(cp_dir) if cp_dir else None,
        partition=str(raw["partition"]) if raw.get("partition") is not None else None,
        offset=int(raw["offset"]) if raw.get("offset") is not None else None,
    )
