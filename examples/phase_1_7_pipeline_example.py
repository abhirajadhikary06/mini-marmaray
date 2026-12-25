"""Minimal end-to-end example using PipelineRunner with Phase 1-7 components."""

from __future__ import annotations

from pathlib import Path
from tempfile import TemporaryDirectory

from mini_marmaray.common.connectors.file_connector import FileSink, FileSource
from mini_marmaray.common.data.avro_payload import AvroPayload
from mini_marmaray.common.job.pipeline_runner import PipelineRunner
from mini_marmaray.common.metadata import CheckpointManager, FileMetadataManager
from mini_marmaray.common.reliability import FailureHandler, RetryPolicy


def main() -> None:
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        source_file = root / "events.jsonl"
        valid_out = root / "valid.jsonl"
        error_out = root / "quarantine.jsonl"
        meta_file = root / "meta.json"

        source_file.write_text(
            '{"id": 1, "amount": 50}\n'
            '{"id": 2, "amount": -10}\n'
            '{"id": 3, "amount": 120}\n',
            encoding="utf-8",
        )

        meta = FileMetadataManager(meta_file)
        runner = PipelineRunner(
            source=FileSource(source_file, file_format="jsonl"),
            sink=FileSink(valid_out, file_format="jsonl"),
            error_sink=FileSink(error_out, file_format="jsonl"),
            checkpoint_manager=CheckpointManager(meta),
            failure_handler=FailureHandler(meta),
            is_valid=lambda p: p.data.get("amount", 0) > 0,
            transform=lambda p: AvroPayload(data={**p.data, "currency": "INR"}),
            retry_policy=RetryPolicy(max_attempts=2, initial_delay_seconds=0.0),
        )

        result = runner.run(run_id="example-001")
        print(
            f"Run {result.run_id}: read={result.records_read}, "
            f"valid={result.valid_count}, errors={result.error_count}, "
            f"checkpoint={result.committed_offset}"
        )


if __name__ == "__main__":
    main()