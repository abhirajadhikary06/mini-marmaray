"""Tests for the optional local Web UI backend."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from mini_marmaray.common.distributed import LocalAtomicFileStateStore, PartitionCheckpointManager  # noqa: E402
from mini_marmaray.ui.app import create_app  # noqa: E402
from mini_marmaray.ui.service import (  # noqa: E402
    build_dag,
    list_checkpoints,
    parse_prometheus_metrics,
)


def test_ui_routes_and_checkpoints(tmp_path: Path) -> None:
    cfg_dir = tmp_path / "configs"
    cfg_dir.mkdir()
    (cfg_dir / "sample.yml").write_text("job_id: ui_job\nengine: local\n", encoding="utf-8")

    cp_dir = tmp_path / "cp"
    mgr = PartitionCheckpointManager(LocalAtomicFileStateStore(cp_dir))
    cur = mgr.load("ui_job")
    mgr.commit_partition(job_id="ui_job", partition="p0", offset=12, expected_version=cur.version)

    client = TestClient(create_app(config_dir=cfg_dir, checkpoint_dir=cp_dir))

    page = client.get("/")
    assert page.status_code == 200
    assert all(
        control in page.text
        for control in ('id="dag-svg"', 'id="btn-dry-run"', 'id="metrics-chart"', 'id="cp-tbody"')
    )
    assert "/static/app.css" in page.text
    assert "/static/app.js" in page.text
    assert 'src="/static/marmaray-long.png"' in page.text
    assert client.get("/static/app.css").status_code == 200
    script = client.get("/static/app.js")
    assert script.status_code == 200
    assert "function renderMetricsChart" in script.text
    assert client.get("/static/marmaray-long.png").status_code == 200

    assert client.get("/openapi.json").json()["info"]["version"] == "0.1.6"
    assert client.get("/api/health").json() == {"status": "ok"}
    configs = client.get("/api/configs").json()
    assert configs[0]["job_id"] == "ui_job"

    cp = client.get("/api/checkpoints", params={"job_id": "ui_job"}).json()
    assert cp["version"] == 1
    assert cp["offsets"] == {"p0": 12}


def test_build_dag_full_and_minimal(tmp_path: Path) -> None:
    full_cfg = tmp_path / "full.yml"
    full_cfg.write_text(
        """
job_id: orders_etl
engine: spark
source:
  path: data/orders.parquet
  format: parquet
transforms:
  - type: rename
    mapping:
      raw_name: customer_name
  - type: select
    columns: [order_id, customer_name]
  - type: filter
    condition: "order_id IS NOT NULL"
dlq:
  valid_condition: "amount > 0"
  error_reason: non_positive_amount
sink:
  table_path: artifacts/orders
  table_format: delta
  write_mode: append
checkpoint_dir: .marmaray/checkpoints
partition: "p0"
offset: 10
""",
        encoding="utf-8",
    )
    dag = build_dag(full_cfg)
    assert [n["type"] for n in dag["nodes"]] == [
        "source",
        "transform",
        "transform",
        "transform",
        "dlq",
        "sink",
        "checkpoint",
    ]
    assert len(dag["edges"]) == len(dag["nodes"]) - 1
    assert dag["nodes"][1]["subtitle"] == "raw_name -> customer_name"
    assert dag["nodes"][5]["metadata"]["table_format"] == "delta"

    minimal_cfg = tmp_path / "minimal.yml"
    minimal_cfg.write_text("job_id: minimal_job\nengine: local\n", encoding="utf-8")
    min_dag = build_dag(minimal_cfg)
    assert [n["type"] for n in min_dag["nodes"]] == ["source", "checkpoint"]


def test_list_checkpoints_and_parse_prometheus_metrics(tmp_path: Path) -> None:
    cp_dir = tmp_path / "checkpoints"
    mgr = PartitionCheckpointManager(LocalAtomicFileStateStore(cp_dir))
    cur = mgr.load("orders_etl")
    mgr.commit_partition(
        job_id="orders_etl",
        partition="p0",
        offset=42,
        expected_version=cur.version,
    )
    cur = mgr.load("orders_etl")
    mgr.commit_partition(
        job_id="orders_etl",
        partition="p1",
        offset=84,
        expected_version=cur.version,
    )

    listed = list_checkpoints(cp_dir)
    assert len(listed) == 1
    assert listed[0]["job_id"] == "orders_etl"
    assert listed[0]["version"] == 2
    assert listed[0]["partition_count"] == 2
    assert listed[0]["offsets"] == {"p0": 42, "p1": 84}

    sample_metrics = """
# HELP marmaray_stage_rows_processed Total rows processed per stage.
# TYPE marmaray_stage_rows_processed counter
marmaray_stage_rows_processed{job_id="orders_etl",stage="sdk_pipeline",status="ok"} 100
marmaray_partition_lag_records{job_id="orders_etl",partition="p0"} 0
marmaray_partition_processing_ms{job_id="orders_etl",partition="p0"} 12.5
"""
    parsed = parse_prometheus_metrics(sample_metrics)
    assert len(parsed["stage"]) == 1
    assert parsed["stage"][0]["value"] == 100
    assert len(parsed["partition"]) == 2


def test_dag_metrics_checkpoints_all_and_dry_run_errors(tmp_path: Path) -> None:
    cfg_dir = tmp_path / "configs"
    cfg_dir.mkdir()
    sample = cfg_dir / "orders.yml"
    sample.write_text(
        """
job_id: orders_ui
engine: spark
source:
  path: data/orders.jsonl
  format: json
transforms:
  - type: rename
    mapping:
      raw_name: customer_name
dlq:
  valid_condition: "amount > 0"
  error_reason: non_positive_amount
sink:
  table_path: artifacts/orders
  table_format: delta
  write_mode: append
checkpoint_dir: .marmaray/checkpoints
""",
        encoding="utf-8",
    )
    minimal = cfg_dir / "minimal.yml"
    minimal.write_text("job_id: minimal_ui\nengine: local\n", encoding="utf-8")

    cp_dir = tmp_path / "cp"
    cp_dir.mkdir()
    mgr = PartitionCheckpointManager(LocalAtomicFileStateStore(cp_dir))
    cur = mgr.load("orders_ui")
    mgr.commit_partition(
        job_id="orders_ui",
        partition="p0",
        offset=5,
        expected_version=cur.version,
    )
    (cp_dir / "orders_ui.prom").write_text(
        'marmaray_stage_rows_processed{job_id="orders_ui",stage="sdk",status="ok"} 5\n',
        encoding="utf-8",
    )

    client = TestClient(create_app(config_dir=cfg_dir, checkpoint_dir=cp_dir))

    dag_resp = client.get("/api/dag", params={"path": "orders.yml"})
    assert dag_resp.status_code == 200
    assert dag_resp.json()["job_id"] == "orders_ui"
    assert [node["type"] for node in dag_resp.json()["nodes"]] == [
        "source",
        "transform",
        "dlq",
        "sink",
        "checkpoint",
    ]

    minimal_dag = client.get("/api/dag", params={"path": "minimal.yml"})
    assert minimal_dag.status_code == 200
    assert [node["type"] for node in minimal_dag.json()["nodes"]] == ["source", "checkpoint"]

    all_cp = client.get("/api/checkpoints/all")
    assert all_cp.status_code == 200
    assert all_cp.json()["count"] == 1

    metrics_resp = client.get("/api/metrics")
    assert metrics_resp.status_code == 200
    assert metrics_resp.json()["has_data"] is True
    assert len(metrics_resp.json()["series"]["stage"]) == 1

    dry_resp = client.post(
        "/api/dry-run",
        json={"path": "orders.yml", "check_source": True},
    )
    assert dry_resp.status_code == 200
    assert dry_resp.json()["sink_writes_performed"] is False
    assert dry_resp.json()["checkpoint_mutated"] is False
    assert dry_resp.json()["transform_count"] == 1
    assert dry_resp.json()["source_exists"] is False

    missing_resp = client.get("/api/dag", params={"path": "does_not_exist.yml"})
    assert missing_resp.status_code == 404
    dag_escape_resp = client.get("/api/dag", params={"path": "../outside.yml"})
    assert dag_escape_resp.status_code == 400

    escape_resp = client.get("/api/validate", params={"path": "../outside.yml"})
    assert escape_resp.status_code == 400


def test_checkpoints_all_empty_and_multi_partition_offsets(tmp_path: Path) -> None:
    cfg_dir = tmp_path / "configs"
    cfg_dir.mkdir()
    cp_dir = tmp_path / "checkpoints"
    client = TestClient(create_app(config_dir=cfg_dir, checkpoint_dir=cp_dir))

    empty = client.get("/api/checkpoints/all")
    assert empty.status_code == 200
    assert empty.json() == {"count": 0, "checkpoints": []}

    mgr = PartitionCheckpointManager(LocalAtomicFileStateStore(cp_dir))
    current = mgr.load("orders")
    mgr.commit_partition(
        job_id="orders",
        partition="p0",
        offset=0,
        expected_version=current.version,
    )
    current = mgr.load("orders")
    mgr.commit_partition(
        job_id="orders",
        partition="p1",
        offset=25,
        expected_version=current.version,
    )

    populated = client.get("/api/checkpoints/all")
    assert populated.status_code == 200
    assert populated.json() == {
        "count": 1,
        "checkpoints": [
            {
                "job_id": "orders",
                "version": 2,
                "offsets": {"p0": 0, "p1": 25},
                "partition_count": 2,
                "source_file": "checkpoint_orders.json",
            }
        ],
    }


def test_metrics_route_handles_missing_empty_prom_and_json_sidecars(tmp_path: Path) -> None:
    cfg_dir = tmp_path / "configs"
    cfg_dir.mkdir()
    cp_dir = tmp_path / "checkpoints"
    client = TestClient(create_app(config_dir=cfg_dir, checkpoint_dir=cp_dir))

    missing = client.get("/api/metrics")
    assert missing.status_code == 200
    assert missing.json()["has_data"] is False
    assert missing.json()["raw"] == ""

    cp_dir.mkdir()
    metrics_file = cp_dir / "snapshot.prom"
    metrics_file.write_text("", encoding="utf-8")
    empty = client.get("/api/metrics")
    assert empty.status_code == 200
    assert empty.json()["has_data"] is False

    prom_text = 'marmaray_partition_lag_records{job_id="orders",partition="p0"} 3\n'
    metrics_file.write_text(prom_text, encoding="utf-8")
    prom_snapshot = client.get("/api/metrics").json()
    assert prom_snapshot["has_data"] is True
    assert prom_snapshot["raw"] == prom_text
    assert prom_snapshot["series"]["partition"][0]["value"] == 3

    json_cp_dir = tmp_path / "json-checkpoints"
    json_cp_dir.mkdir()
    (json_cp_dir / "snapshot.json").write_text(
        json.dumps({"prometheus_metrics": prom_text}),
        encoding="utf-8",
    )
    json_client = TestClient(create_app(config_dir=cfg_dir, checkpoint_dir=json_cp_dir))
    json_snapshot = json_client.get("/api/metrics").json()
    assert json_snapshot["has_data"] is True
    assert json_snapshot["raw"] == prom_text
    assert json_snapshot["series"]["partition"][0]["value"] == 3


def test_dry_run_checks_existing_and_missing_source_files(tmp_path: Path) -> None:
    cfg_dir = tmp_path / "configs"
    cfg_dir.mkdir()
    existing_source = tmp_path / "existing.jsonl"
    existing_source.write_text('{"order_id": 1}\n', encoding="utf-8")
    missing_source = tmp_path / "missing.jsonl"

    for name, job_id, source_path in (
        ("existing.yml", "existing_source", existing_source),
        ("missing.yml", "missing_source", missing_source),
    ):
        (cfg_dir / name).write_text(
            f"""
job_id: {job_id}
engine: spark
source:
  path: {json.dumps(str(source_path))}
  format: json
transforms:
  - type: filter
    condition: "order_id > 0"
sink:
  table_path: artifacts/orders
  table_format: delta
  write_mode: append
""",
            encoding="utf-8",
        )

    client = TestClient(create_app(config_dir=cfg_dir, checkpoint_dir=tmp_path / "cp"))
    for filename, expected_source_exists in (
        ("existing.yml", True),
        ("missing.yml", False),
    ):
        response = client.post(
            "/api/dry-run",
            json={"path": filename, "check_source": True},
        )
        assert response.status_code == 200
        assert response.json()["source_exists"] is expected_source_exists
        assert response.json()["sink_writes_performed"] is False
        assert response.json()["checkpoint_mutated"] is False
        assert response.json()["transform_count"] == 1
