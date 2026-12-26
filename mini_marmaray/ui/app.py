"""FastAPI application for the local mini-marmaray Web UI."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

from mini_marmaray.cli import _build_pipeline
from mini_marmaray.config import load_pipeline_config
from mini_marmaray.ui.service import (
    build_dag,
    discover_configs,
    list_checkpoints,
    parse_prometheus_metrics,
    read_checkpoint,
    validate_config_file,
)


class DryRunRequest(BaseModel):
    path: str
    check_source: bool = False


_HTML = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <title>mini-marmaray Local UI</title>
  <style>
    body { font-family: system-ui, sans-serif; background: #0d1117; color: #e6edf3; margin: 2rem; }
    .card {
      background: #161b22;
      border: 1px solid #30363d;
      border-radius: 8px;
      padding: 1rem;
      margin-bottom: 1rem;
    }
    pre { background: #010409; padding: 0.75rem; border-radius: 6px; overflow: auto; }
    code { color: #79c0ff; }
  </style>
</head>
<body>
  <h1>mini-marmaray Local UI</h1>
  <div class="card">
    <h2>Endpoints</h2>
    <ul>
      <li><code>GET /api/configs</code> — list YAML configs</li>
      <li><code>GET /api/validate?path=...</code> — validate a YAML pipeline</li>
      <li><code>GET /api/dag?path=...</code> — DAG layout, lineage & raw YAML</li>
      <li><code>GET /api/checkpoints?job_id=...</code> — inspect CAS version & offsets</li>
      <li><code>GET /api/checkpoints/all</code> — list all persisted checkpoints</li>
      <li><code>GET /api/metrics</code> — parsed & raw Prometheus metrics snapshot</li>
      <li><code>POST /api/dry-run</code> — safe config/transform dry-run check</li>
    </ul>
  </div>
  <div class="card">
    <h2>Configs</h2>
    <pre id="configs">Loading...</pre>
  </div>
  <script>
    fetch('/api/configs').then(r => r.json()).then(d => {
      document.getElementById('configs').textContent = JSON.stringify(d, null, 2);
    });
  </script>
</body>
</html>
"""


def _resolve_config_path(config_dir: Path, raw_path: str) -> Path:
    target = Path(raw_path)
    resolved = target if target.is_absolute() else (config_dir / target)
    resolved_abs = resolved.resolve()
    config_root = config_dir.resolve()
    if (
        not target.is_absolute()
        and config_root not in resolved_abs.parents
        and resolved_abs != config_root
    ):
        raise HTTPException(status_code=400, detail="Config path escapes config_dir")
    if not resolved_abs.exists():
        raise HTTPException(status_code=404, detail=f"Config file not found: {raw_path}")
    return resolved_abs


def _collect_metrics_text(checkpoint_dir: Path) -> str:
    """Gather Prometheus metrics from checkpoint sidecar files if present."""
    if not checkpoint_dir.exists():
        return ""
    chunks: list[str] = []
    for candidate in sorted(checkpoint_dir.rglob("*.prom")):
        try:
            chunks.append(candidate.read_text(encoding="utf-8"))
        except OSError:
            continue
    if chunks:
        return "\n".join(chunks)

    for candidate in sorted(checkpoint_dir.rglob("*.json")):
        try:
            data = json.loads(candidate.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if isinstance(data, dict) and isinstance(data.get("prometheus_metrics"), str):
            chunks.append(data["prometheus_metrics"])
    return "\n".join(chunks)


def create_app(
    *,
    config_dir: Path = Path("examples"),
    checkpoint_dir: Path = Path(".marmaray/checkpoints"),
) -> FastAPI:
    app = FastAPI(title="mini-marmaray Local UI", version="0.1.2")

    @app.get("/", response_class=HTMLResponse)
    def index() -> str:
        return _HTML

    @app.get("/api/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/api/configs")
    def list_configs() -> list[dict[str, object]]:
        try:
            items = discover_configs(config_dir)
        except (FileNotFoundError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return [
            {
                "file": c.file,
                "job_id": c.job_id,
                "engine": c.engine,
                "transform_count": c.transform_count,
                "has_dlq": c.has_dlq,
                "has_sink": c.has_sink,
                "checkpoint_dir": c.checkpoint_dir,
            }
            for c in items
        ]

    @app.get("/api/validate")
    def validate(path: str = Query(..., min_length=1)) -> dict[str, object]:
        target = _resolve_config_path(config_dir, path)
        try:
            return validate_config_file(target)
        except (FileNotFoundError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/api/dag")
    def dag(path: str = Query(..., min_length=1)) -> dict[str, Any]:
        target = _resolve_config_path(config_dir, path)
        try:
            return build_dag(target)
        except (FileNotFoundError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/api/checkpoints")
    def checkpoints(job_id: str = Query(..., min_length=1)) -> dict[str, object]:
        return read_checkpoint(checkpoint_dir, job_id)

    @app.get("/api/checkpoints/all")
    def checkpoints_all() -> dict[str, object]:
        items = list_checkpoints(checkpoint_dir)
        return {"count": len(items), "checkpoints": items}

    @app.get("/api/metrics")
    def metrics() -> dict[str, Any]:
        raw_text = _collect_metrics_text(checkpoint_dir)
        parsed = parse_prometheus_metrics(raw_text)
        return {
            "raw": raw_text,
            "series": parsed,
            "has_data": bool(raw_text.strip()),
        }

    @app.post("/api/dry-run")
    def dry_run(payload: DryRunRequest) -> dict[str, Any]:
        target = _resolve_config_path(config_dir, payload.path)
        try:
            cfg = load_pipeline_config(target)
            pipeline = _build_pipeline(cfg)
        except (FileNotFoundError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        source_exists: bool | None = None
        if payload.check_source and cfg.source is not None:
            source_exists = Path(cfg.source.path).exists()

        return {
            "dry_run": True,
            "sink_writes_performed": False,
            "checkpoint_mutated": False,
            "job_id": cfg.job_id,
            "engine": cfg.engine,
            "transform_count": len(pipeline._transforms),
            "has_dlq": pipeline._dlq_policy is not None,
            "has_sink": pipeline._lakehouse_sink is not None,
            "source_exists": source_exists,
        }

    return app
