"""FastAPI application for the local mini-marmaray Web UI."""

from __future__ import annotations

from pathlib import Path

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse

from mini_marmaray.ui.service import discover_configs, read_checkpoint, validate_config_file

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
      <li><code>GET /api/checkpoints?job_id=...</code> — inspect CAS version &amp; offsets</li>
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


def create_app(
    *,
    config_dir: Path = Path("examples"),
    checkpoint_dir: Path = Path(".marmaray/checkpoints"),
) -> FastAPI:
    app = FastAPI(title="mini-marmaray Local UI", version="0.1.1")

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
        target = Path(path)
        if not target.is_absolute():
            target = config_dir / target
        try:
            return validate_config_file(target)
        except (FileNotFoundError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/api/checkpoints")
    def checkpoints(job_id: str = Query(..., min_length=1)) -> dict[str, object]:
        return read_checkpoint(checkpoint_dir, job_id)

    return app
