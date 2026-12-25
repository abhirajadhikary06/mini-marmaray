"""Job execution manager with lifecycle state tracking, timeouts, and shutdown."""

from __future__ import annotations

import logging
import re
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FuturesTimeoutError
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

from mini_marmaray.common.job.job_dag import JobDag

logger = logging.getLogger(__name__)

_SECRET_PAIR_RE = re.compile(
    r"(?i)\b(password|passwd|secret|token|api_key|apikey|authorization)\b\s*[:=]\s*([^\s,;]+)"
)
_BEARER_RE = re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._\-]+")


def sanitize_log_text(text: str) -> str:
    """Redact common credential patterns from log messages."""
    redacted = _SECRET_PAIR_RE.sub(r"\1=***REDACTED***", text)
    return _BEARER_RE.sub("Bearer ***REDACTED***", redacted)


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
    """Executes a ``JobDag`` in topological order with timeouts and graceful shutdown."""

    def __init__(
        self,
        dag: JobDag,
        *,
        run_id: str | None = None,
        job_timeout_seconds: float | None = None,
        stop_event: threading.Event | None = None,
    ) -> None:
        if job_timeout_seconds is not None and job_timeout_seconds <= 0:
            raise ValueError("job_timeout_seconds must be positive")
        self._dag = dag
        self._run_id = run_id or uuid.uuid4().hex[:12]
        self._job_timeout_seconds = job_timeout_seconds
        self._stop_event = stop_event or threading.Event()
        self._records: dict[str, JobExecutionRecord] = {}

    @property
    def run_id(self) -> str:
        """Return the correlation identifier for this manager run."""
        return self._run_id

    def request_shutdown(self) -> None:
        """Signal graceful shutdown after the currently running job finishes."""
        self._stop_event.set()
        logger.info("run_id=%s graceful shutdown requested", self._run_id)

    def get_status(self, job_name: str) -> JobStatus:
        """Return the current lifecycle status for ``job_name``."""
        if job_name not in self._records:
            raise KeyError(f"No execution record for job '{job_name}'")
        return self._records[job_name].status

    def get_records(self) -> dict[str, JobExecutionRecord]:
        """Return a shallow copy of all job execution records."""
        return dict(self._records)

    def run(self) -> dict[str, JobExecutionRecord]:
        """Execute jobs in DAG order, stopping on failure, timeout, or shutdown.

        A timed-out callable cannot be forcibly stopped and may continue in the background.
        """
        ordered_jobs = self._dag.get_execution_order()
        self._records = {node.name: JobExecutionRecord(job_name=node.name) for node in ordered_jobs}
        logger.info("run_id=%s starting DAG with %d jobs", self._run_id, len(ordered_jobs))

        stop_remaining = False
        for node in ordered_jobs:
            record = self._records[node.name]
            if stop_remaining or self._stop_event.is_set():
                record.status = JobStatus.SKIPPED
                logger.info("run_id=%s job=%s status=skipped", self._run_id, node.name)
                continue

            record.status = JobStatus.RUNNING
            record.started_at = datetime.now(UTC).isoformat()
            logger.info("run_id=%s job=%s status=running", self._run_id, node.name)

            timed_out = False
            try:
                if self._job_timeout_seconds is None:
                    node.action()
                else:
                    pool = ThreadPoolExecutor(max_workers=1)
                    future = pool.submit(node.action)
                    timed_out = False
                    try:
                        future.result(timeout=self._job_timeout_seconds)
                    except FuturesTimeoutError:
                        if future.done():
                            raise
                        timed_out = True
                        future.cancel()
                    finally:
                        pool.shutdown(wait=not timed_out, cancel_futures=timed_out)
            except Exception as exc:  # noqa: BLE001
                safe_error = sanitize_log_text(str(exc))
                record.status = JobStatus.FAILED
                record.error = safe_error
                record.finished_at = datetime.now(UTC).isoformat()
                logger.error(
                    "run_id=%s job=%s status=failed error=%s",
                    self._run_id,
                    node.name,
                    safe_error,
                )
                stop_remaining = True
            else:
                record.status = JobStatus.FAILED if timed_out else JobStatus.SUCCEEDED
                record.finished_at = datetime.now(UTC).isoformat()
                if timed_out:
                    record.error = f"Job '{node.name}' timed out after {self._job_timeout_seconds}s"
                    logger.error(
                        "run_id=%s job=%s status=failed error=%s",
                        self._run_id,
                        node.name,
                        record.error,
                    )
                    stop_remaining = True
                else:
                    logger.info("run_id=%s job=%s status=succeeded", self._run_id, node.name)

        return self.get_records()
