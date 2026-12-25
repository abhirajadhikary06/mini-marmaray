"""End-to-end runner connecting source, fork/processors, sink commit, retries, and checkpoints."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field

from mini_marmaray.common.data.avro_payload import AvroPayload
from mini_marmaray.common.forkoperator.fork_operator import ForkOperator
from mini_marmaray.common.forkoperator.record_processors import (
    ErrorRecordEnvelope,
    ErrorRecordProcessor,
    ValidRecordProcessor,
)
from mini_marmaray.common.job.job_dag import JobDag
from mini_marmaray.common.job.job_manager import JobManager
from mini_marmaray.common.metadata.checkpoint_manager import CheckpointManager
from mini_marmaray.common.reliability.failure_handler import FailureHandler
from mini_marmaray.common.reliability.retry import RetryPolicy, run_with_retry
from mini_marmaray.common.sinks.commitable_sink import CommitableSink
from mini_marmaray.common.sinks.sink import ISink
from mini_marmaray.common.sources.source import ISource
from mini_marmaray.common.sources.work_unit_calculator import IWorkUnitCalculator


@dataclass
class PipelineRunResult:
    """Summary returned by ``PipelineRunner.run()``."""

    run_id: str
    records_read: int = 0
    valid_count: int = 0
    error_count: int = 0
    committed_offset: int | None = None
    work_unit_count: int = 0
    errors: list[ErrorRecordEnvelope[AvroPayload]] = field(default_factory=list)


class PipelineRunner:
    """Wires Phase 1-7 components into a single DAG-managed ingestion run."""

    def __init__(
        self,
        *,
        source: ISource,
        sink: ISink,
        checkpoint_manager: CheckpointManager,
        failure_handler: FailureHandler,
        work_unit_calculator: IWorkUnitCalculator | None = None,
        is_valid: Callable[[AvroPayload], bool] | None = None,
        transform: Callable[[AvroPayload], AvroPayload] | None = None,
        error_sink: ISink | None = None,
        retry_policy: RetryPolicy | None = None,
        fork_operator: ForkOperator | None = None,
        valid_processor: ValidRecordProcessor | None = None,
        error_processor: ErrorRecordProcessor | None = None,
    ) -> None:
        self._source = source
        self._sink = sink
        self._checkpoints = checkpoint_manager
        self._failure_handler = failure_handler
        self._work_unit_calculator = work_unit_calculator
        self._is_valid = is_valid or (lambda _: True)
        self._transform = transform
        self._error_sink = error_sink
        self._retry_policy = retry_policy or RetryPolicy(max_attempts=1, initial_delay_seconds=0.0)
        self._fork = fork_operator or ForkOperator()
        self._valid_processor = valid_processor or ValidRecordProcessor()
        self._error_processor = error_processor or ErrorRecordProcessor()

    def run(self, run_id: str, next_offset: int | None = None) -> PipelineRunResult:
        """Execute plan -> read -> fork/process -> sink commit -> checkpoint."""
        result = PipelineRunResult(run_id=run_id)
        raw_payloads: list[AvroPayload] = []
        valid_payloads: list[AvroPayload] = []
        error_envelopes: list[ErrorRecordEnvelope[AvroPayload]] = []

        def plan_stage() -> None:
            if self._work_unit_calculator is None:
                return
            last_offset = self._checkpoints.get_recovery_offset()
            self._work_unit_calculator.init_previous_run_state(
                {"last_offset": last_offset} if last_offset is not None else None
            )
            units = self._work_unit_calculator.compute_work_units()
            result.work_unit_count = len(units)

        def read_stage() -> None:
            nonlocal raw_payloads
            raw_payloads = run_with_retry(
                lambda: list(self._source.get_data()),
                self._retry_policy,
            )
            result.records_read = len(raw_payloads)

        def fork_and_process_stage() -> None:
            nonlocal valid_payloads, error_envelopes
            fork_result = self._fork.fork_records(raw_payloads, self._is_valid)
            valid_payloads = self._valid_processor.process_records(
                fork_result.valid,
                transform=self._transform,
            )
            error_envelopes = self._error_processor.process_errors(fork_result.errors)
            result.valid_count = len(valid_payloads)
            result.error_count = len(error_envelopes)
            result.errors = error_envelopes

        def write_and_commit_stage() -> None:
            if self._error_sink is not None and error_envelopes:
                error_payloads = [
                    AvroPayload(
                        data={
                            "record": env.record.data,
                            "reason": env.reason,
                            "recorded_at": env.recorded_at,
                            "metadata": env.metadata,
                        }
                    )
                    for env in error_envelopes
                ]
                self._error_sink.write(error_payloads)

            def do_write() -> None:
                if isinstance(self._sink, CommitableSink):
                    self._sink.prepare()
                    try:
                        self._sink.write(valid_payloads)
                        self._sink.commit()
                    except Exception:
                        self._sink.abort()
                        raise
                else:
                    self._sink.write(valid_payloads)

            run_with_retry(do_write, self._retry_policy)

        def checkpoint_stage() -> None:
            offset_to_save = (
                next_offset if next_offset is not None else result.records_read
            )
            self._checkpoints.save_checkpoint(run_id=run_id, last_offset=offset_to_save)
            result.committed_offset = offset_to_save

        dag = JobDag()
        dag.add_job("plan", plan_stage)
        dag.add_job("read", read_stage, dependencies=["plan"])
        dag.add_job("fork_and_process", fork_and_process_stage, dependencies=["read"])
        dag.add_job(
            "write_and_commit",
            write_and_commit_stage,
            dependencies=["fork_and_process"],
        )
        dag.add_job("checkpoint", checkpoint_stage, dependencies=["write_and_commit"])

        manager = JobManager(dag)
        records = manager.run()
        failed_jobs = [rec for rec in records.values() if rec.status.value == "failed"]
        if failed_jobs:
            failed = failed_jobs[0]
            cleanup = self._sink.abort if isinstance(self._sink, CommitableSink) else None
            self._failure_handler.handle_failure(
                stage=failed.job_name,
                run_id=run_id,
                error=RuntimeError(failed.error or "Pipeline stage failed"),
                cleanup=cleanup,
            )
            raise RuntimeError(f"Pipeline failed at stage '{failed.job_name}': {failed.error}")

        return result