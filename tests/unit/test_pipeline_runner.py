"""Unit tests for the end-to-end PipelineRunner."""

from pathlib import Path

from mini_marmaray.common.connectors.file_connector import FileSink, FileSource
from mini_marmaray.common.data.avro_payload import AvroPayload
from mini_marmaray.common.job.pipeline_runner import PipelineRunner
from mini_marmaray.common.metadata import CheckpointManager, FileMetadataManager
from mini_marmaray.common.reliability import FailureHandler, RetryPolicy


def test_pipeline_runner_end_to_end(tmp_path: Path) -> None:
    source_file = tmp_path / "input.jsonl"
    valid_file = tmp_path / "valid.jsonl"
    error_file = tmp_path / "errors.jsonl"
    meta_file = tmp_path / "meta.json"

    source_file.write_text(
        '{"id": 1, "amount": 100}\n'
        '{"id": 2, "amount": -5}\n'
        '{"id": 3, "amount": 250}\n',
        encoding="utf-8",
    )

    meta = FileMetadataManager(meta_file)
    checkpoints = CheckpointManager(meta)
    runner = PipelineRunner(
        source=FileSource(source_file, file_format="jsonl"),
        sink=FileSink(valid_file, file_format="jsonl"),
        error_sink=FileSink(error_file, file_format="jsonl"),
        checkpoint_manager=checkpoints,
        failure_handler=FailureHandler(meta),
        is_valid=lambda p: p.data.get("amount", 0) > 0,
        transform=lambda p: AvroPayload(data={**p.data, "normalized": True}),
        retry_policy=RetryPolicy(max_attempts=2, initial_delay_seconds=0.0),
    )

    result = runner.run(run_id="run-001", next_offset=3)

    assert result.records_read == 3
    assert result.valid_count == 2
    assert result.error_count == 1
    assert result.committed_offset == 3
    assert checkpoints.get_recovery_offset() == 3

    valid_rows = FileSource(valid_file, file_format="jsonl").read()
    assert valid_rows == [
        {"id": 1, "amount": 100, "normalized": True},
        {"id": 3, "amount": 250, "normalized": True},
    ]

    error_rows = FileSource(error_file, file_format="jsonl").read()
    assert len(error_rows) == 1
    assert error_rows[0]["record"] == {"id": 2, "amount": -5}