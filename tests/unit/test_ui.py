"""Tests for the optional local Web UI backend."""

from __future__ import annotations

from pathlib import Path

import pytest

fastapi = pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from mini_marmaray.common.distributed import LocalAtomicFileStateStore, PartitionCheckpointManager  # noqa: E402
from mini_marmaray.ui.app import create_app  # noqa: E402


def test_ui_routes_and_checkpoints(tmp_path: Path) -> None:
    cfg_dir = tmp_path / "configs"
    cfg_dir.mkdir()
    (cfg_dir / "sample.yml").write_text("job_id: ui_job\nengine: local\n", encoding="utf-8")

    cp_dir = tmp_path / "cp"
    mgr = PartitionCheckpointManager(LocalAtomicFileStateStore(cp_dir))
    cur = mgr.load("ui_job")
    mgr.commit_partition(job_id="ui_job", partition="p0", offset=12, expected_version=cur.version)

    client = TestClient(create_app(config_dir=cfg_dir, checkpoint_dir=cp_dir))

    assert client.get("/api/health").json() == {"status": "ok"}
    configs = client.get("/api/configs").json()
    assert configs[0]["job_id"] == "ui_job"

    cp = client.get("/api/checkpoints", params={"job_id": "ui_job"}).json()
    assert cp["version"] == 1
    assert cp["offsets"] == {"p0": 12}
