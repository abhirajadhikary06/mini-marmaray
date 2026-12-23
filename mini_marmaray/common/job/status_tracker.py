"""Live status tracking for jobs inside a pipeline run."""

from __future__ import annotations

from mini_marmaray.common.job.job_manager import JobExecutionRecord, JobStatus


class StatusTracker:
    """Tracks job statuses and provides quick health/completion checks."""

    def __init__(self) -> None:
        self._statuses: dict[str, JobStatus] = {}

    def update(self, job_name: str, status: JobStatus) -> None:
        """Update the tracked status for a job."""
        self._statuses[job_name] = status

    def sync_from_records(self, records: dict[str, JobExecutionRecord]) -> None:
        """Sync all job statuses from a ``JobManager`` execution result."""
        for name, record in records.items():
            self._statuses[name] = record.status

    def get_status(self, job_name: str) -> JobStatus:
        """Return the tracked status for ``job_name``."""
        if job_name not in self._statuses:
            raise KeyError(f"Job '{job_name}' is not tracked")
        return self._statuses[job_name]

    def has_failures(self) -> bool:
        """Return True if any tracked job failed."""
        return any(status == JobStatus.FAILED for status in self._statuses.values())

    def is_complete(self) -> bool:
        """Return True if all tracked jobs reached a terminal state."""
        if not self._statuses:
            return False
        terminal = {JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.SKIPPED}
        return all(status in terminal for status in self._statuses.values())

    def snapshot(self) -> dict[str, str]:
        """Return a serializable mapping of ``job_name -> status_value``."""
        return {name: status.value for name, status in self._statuses.items()}
