"""Backend helpers for the local mini-marmaray Web UI."""

from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from mini_marmaray.cli import _build_pipeline
from mini_marmaray.common.distributed import LocalAtomicFileStateStore, PartitionCheckpointManager
from mini_marmaray.config import PipelineConfig, load_pipeline_config

_METRIC_LINE_RE = re.compile(
    r"^(?P<name>[a-zA-Z_:][a-zA-Z0-9_:]*)"
    r"(?:\{(?P<labels>[^}]*)\})?\s+"
    r"(?P<value>[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?)$"
)
_LABEL_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="([^"]*)"')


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
    """Load all YAML pipeline configs in a directory."""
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


def list_checkpoints(checkpoint_dir: Path) -> list[dict[str, Any]]:
    """Discover all persisted checkpoints across a checkpoint directory."""
    if not checkpoint_dir.exists():
        return []

    records: list[dict[str, Any]] = []
    seen_jobs: set[str] = set()

    for candidate in sorted(checkpoint_dir.rglob("*.json")):
        try:
            raw = json.loads(candidate.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if not isinstance(raw, dict):
            continue

        payload = raw.get("payload", raw)
        if not isinstance(payload, dict):
            continue

        job_id = payload.get("job_id", raw.get("job_id"))
        if not isinstance(job_id, str) or not job_id:
            job_id = candidate.stem.removeprefix("checkpoint_")
        if job_id in seen_jobs:
            continue
        seen_jobs.add(job_id)

        offsets_raw = payload.get("offsets", {})
        offsets = (
            {str(k): int(v) for k, v in offsets_raw.items()}
            if isinstance(offsets_raw, dict)
            else {}
        )
        version = int(raw.get("version", 0))
        records.append(
            {
                "job_id": job_id,
                "version": version,
                "offsets": offsets,
                "partition_count": len(offsets),
                "source_file": str(candidate.relative_to(checkpoint_dir)),
            }
        )

    return sorted(records, key=lambda item: str(item["job_id"]))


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


def build_dag(config_path: Path) -> dict[str, Any]:
    """Synthesize a lineage DAG (nodes, edges, raw YAML) from a YAML pipeline config."""
    cfg = load_pipeline_config(config_path)
    raw_yaml = config_path.read_text(encoding="utf-8")

    nodes: list[dict[str, Any]] = []
    edges: list[dict[str, str]] = []

    # 1. Source node
    source_meta: dict[str, Any] = (
        {"path": cfg.source.path, "format": cfg.source.format}
        if cfg.source is not None
        else {"path": None, "format": "none"}
    )
    nodes.append(
        {
            "id": "source",
            "type": "source",
            "label": source_meta["format"] or "source",
            "subtitle": source_meta["path"] or "unconfigured",
            "metadata": source_meta,
        }
    )
    prev_id = "source"

    # 2. Transform nodes
    for idx, transform in enumerate(cfg.transforms):
        node_id = f"transform_{idx}"
        t_type = transform.type
        meta: dict[str, Any]
        if t_type == "rename":
            meta = {"mapping": transform.mapping}
            subtitle = ", ".join(f"{key} -> {value}" for key, value in transform.mapping.items())
        elif t_type == "select":
            meta = {"columns": list(transform.columns)}
            subtitle = ", ".join(transform.columns)
        else:
            meta = {"condition": transform.condition}
            subtitle = transform.condition

        nodes.append(
            {
                "id": node_id,
                "type": "transform",
                "label": t_type,
                "subtitle": subtitle,
                "metadata": {"type": t_type, **meta},
            }
        )
        edges.append(
            {
                "id": f"e_{prev_id}_{node_id}",
                "source": prev_id,
                "target": node_id,
                "kind": "flow",
            }
        )
        prev_id = node_id

    # 3. Optional DLQ gate node
    if cfg.dlq is not None:
        dlq_id = "dlq"
        dlq_meta = {
            "valid_condition": cfg.dlq.valid_condition,
            "error_reason": cfg.dlq.error_reason,
        }
        nodes.append(
            {
                "id": dlq_id,
                "type": "dlq",
                "label": "dlq_gate",
                "subtitle": cfg.dlq.valid_condition,
                "metadata": dlq_meta,
            }
        )
        edges.append(
            {
                "id": f"e_{prev_id}_{dlq_id}",
                "source": prev_id,
                "target": dlq_id,
                "kind": "flow",
            }
        )
        prev_id = dlq_id

    # 4. Optional Lakehouse sink node
    if cfg.sink is not None:
        sink_id = "sink"
        sink_meta = {
            "table_path": cfg.sink.table_path,
            "table_format": cfg.sink.table_format,
            "write_mode": cfg.sink.write_mode,
            "primary_key_columns": list(cfg.sink.primary_key_columns),
            "partition_by": list(cfg.sink.partition_by),
        }
        nodes.append(
            {
                "id": sink_id,
                "type": "sink",
                "label": f"{cfg.sink.table_format} ({cfg.sink.write_mode})",
                "subtitle": cfg.sink.table_path,
                "metadata": sink_meta,
            }
        )
        edges.append(
            {
                "id": f"e_{prev_id}_{sink_id}",
                "source": prev_id,
                "target": sink_id,
                "kind": "flow",
            }
        )
        prev_id = sink_id

    # 5. Checkpoint node
    cp_id = "checkpoint"
    cp_meta = {
        "checkpoint_dir": cfg.checkpoint_dir,
        "partition": cfg.partition,
        "offset": cfg.offset,
    }
    nodes.append(
        {
            "id": cp_id,
            "type": "checkpoint",
            "label": "cas_checkpoint",
            "subtitle": cfg.checkpoint_dir or "disabled",
            "metadata": cp_meta,
        }
    )
    edges.append(
        {
            "id": f"e_{prev_id}_{cp_id}",
            "source": prev_id,
            "target": cp_id,
            "kind": "checkpoint",
        }
    )

    return {
        "job_id": cfg.job_id,
        "engine": cfg.engine,
        "file": config_path.name,
        "nodes": nodes,
        "edges": edges,
        "raw_yaml": raw_yaml,
    }


def parse_prometheus_metrics(text: str) -> dict[str, list[dict[str, Any]]]:
    """Parse Prometheus text exposition into stage and partition metric series."""
    stage_series: list[dict[str, Any]] = []
    partition_series: list[dict[str, Any]] = []
    other_series: list[dict[str, Any]] = []

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        match = _METRIC_LINE_RE.match(line)
        if not match:
            continue

        name = match.group("name")
        labels_raw = match.group("labels") or ""
        labels = dict(_LABEL_RE.findall(labels_raw))
        val_str = match.group("value")
        value: int | float = (
            float(val_str) if ("." in val_str or "e" in val_str.lower()) else int(val_str)
        )

        entry = {"name": name, "labels": labels, "value": value}
        if name.startswith("marmaray_stage_"):
            stage_series.append(entry)
        elif name.startswith("marmaray_partition_"):
            partition_series.append(entry)
        else:
            other_series.append(entry)

    return {
        "stage": stage_series,
        "partition": partition_series,
        "other": other_series,
    }
