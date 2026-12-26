"""Unit tests for YAML pipeline config loading and marmaray CLI."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from mini_marmaray.cli import _build_pipeline, main
from mini_marmaray.common.distributed import LocalAtomicFileStateStore, PartitionCheckpointManager
from mini_marmaray.config import load_pipeline_config


def test_load_example_pipeline_config() -> None:
    cfg_path = Path("examples/pipeline.yml")
    cfg = load_pipeline_config(cfg_path)

    assert cfg.job_id == "orders_etl_v1"
    assert cfg.engine == "spark"
    assert cfg.source is not None
    assert cfg.source.path == "data/orders_events.parquet"
    assert len(cfg.transforms) == 3
    assert cfg.dlq is not None
    assert cfg.dlq.valid_condition == "amount > 0"
    assert cfg.sink is not None
    assert cfg.sink.table_format == "delta"
    assert cfg.sink.write_mode == "append"
    assert cfg.partition == "orders:0"
    assert cfg.offset == 100


def test_load_pipeline_config_errors(tmp_path: Path) -> None:
    missing = tmp_path / "missing.yml"
    with pytest.raises(FileNotFoundError):
        load_pipeline_config(missing)

    bad_job = tmp_path / "bad_job.yml"
    bad_job.write_text("engine: spark\n", encoding="utf-8")
    with pytest.raises(ValueError, match="job_id"):
        load_pipeline_config(bad_job)

    bad_filter = tmp_path / "bad_filter.yml"
    bad_filter.write_text(
        "job_id: demo\ntransforms:\n  - type: filter\n    condition: '   '\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="condition"):
        load_pipeline_config(bad_filter)

    bad_format = tmp_path / "bad_format.yml"
    bad_format.write_text(
        "job_id: demo\nsink:\n  table_path: /tmp/t\n  table_format: parquet\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="table_format"):
        load_pipeline_config(bad_format)


def test_build_pipeline_from_config(tmp_path: Path) -> None:
    cfg_file = tmp_path / "pipeline.yml"
    cfg_file.write_text(
        """
job_id: sdk_from_yaml
checkpoint_dir: /tmp/marmaray-cp
transforms:
  - type: rename
    mapping:
      a: b
  - type: select
    columns: [b]
dlq:
  valid_condition: "b IS NOT NULL"
  error_reason: missing_b
sink:
  table_path: /tmp/marmaray-sink
  table_format: iceberg
  write_mode: overwrite
""",
        encoding="utf-8",
    )
    cfg = load_pipeline_config(cfg_file)
    pipeline = _build_pipeline(cfg)

    assert pipeline.job_id == "sdk_from_yaml"
    assert len(pipeline._transforms) == 2
    assert pipeline._dlq_policy is not None
    assert pipeline._lakehouse_sink is not None


def test_cli_validate_and_status(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    cfg_file = tmp_path / "valid.yml"
    cfg_file.write_text("job_id: cli_check\nengine: local\n", encoding="utf-8")

    rc = main(["validate", str(cfg_file)])
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload == {"valid": True, "job_id": "cli_check", "engine": "local"}

    cp_dir = tmp_path / "checkpoints"
    mgr = PartitionCheckpointManager(LocalAtomicFileStateStore(cp_dir))
    current = mgr.load("cli_check")
    mgr.commit_partition(
        job_id="cli_check",
        partition="p0",
        offset=7,
        expected_version=current.version,
    )

    rc_status = main(["status", "--job-id", "cli_check", "--checkpoint-dir", str(cp_dir)])
    assert rc_status == 0
    status_payload = json.loads(capsys.readouterr().out)
    assert status_payload["job_id"] == "cli_check"
    assert status_payload["version"] == 1
    assert status_payload["offsets"] == {"p0": 7}
