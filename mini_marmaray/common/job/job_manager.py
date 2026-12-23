"""Job execution manager with lifecycle state tracking."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

from mini_marmaray.common.job.job_dag import JobDag


class JobStatus(StrEnum):
    """Lifecycle states for a job executed by ``JobManager``."""

    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    SKIPPED = "skipped"


@dataclass
class JobExecutionRecord:
    """Tracks the lifecycle outcome of a single job run."""

    job_name: str
    status: JobStatus = JobStatus.PENDING
    started_at: str | None = None
    finished_at: str | None = None
    error: str | None = None


class JobManager:
    """Executes a ``JobDag`` in topological order and manages job lifecycle states."""

    def __init__(self, dag: JobDag) -> None:
        self._dag = dag
        self._records: dict[str, JobExecutionRecord] = {}

    def get_status(self, job_name: str) -> JobStatus:
        """Return the current lifecycle status for ``job_name``."""
        if job_name not in self._records:
            raise KeyError(f"No execution record for job '{job_name}'")
        return self._records[job_name].status

    def get_records(self) -> dict[str, JobExecutionRecord]:
        """Return a shallow copy of all job execution records."""
        return dict(self._records)

    def run(self) -> dict[str, JobExecutionRecord]:
        """Execute all jobs in DAG order, stopping downstream execution on failure."""
        ordered_jobs = self._dag.get_execution_order()
        self._records = {node.name: JobExecutionRecord(job_name=node.name) for node in ordered_jobs}

        failed = False
        for node in ordered_jobs:
            record = self._records[node.name]
            if failed:
                record.status = JobStatus.SKIPPED
                continue

            record.status = JobStatus.RUNNING
            record.started_at = datetime.now(UTC).isoformat()
            try:
                node.action()
            except Exception as exc:  # noqa: BLE001
                record.status = JobStatus.FAILED
                record.error = str(exc)
                record.finished_at = datetime.now(UTC).isoformat()
                failed = True
            else:
                record.status = JobStatus.SUCCEEDED
                record.finished_at = datetime.now(UTC).isoformat()

        return self.get_records()
