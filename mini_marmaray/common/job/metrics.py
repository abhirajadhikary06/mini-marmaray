"""Metrics collection for job execution and pipeline runs."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from mini_marmaray.common.job.job_manager import JobExecutionRecord, JobStatus


@dataclass
class JobMetrics:
    """Aggregated timing and outcome metrics for a DAG run."""

    total_jobs: int = 0
    succeeded: int = 0
    failed: int = 0
    skipped: int = 0
    job_durations_ms: dict[str, float] = field(default_factory=dict)
    counters: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_jobs": self.total_jobs,
            "succeeded": self.succeeded,
            "failed": self.failed,
            "skipped": self.skipped,
            "job_durations_ms": dict(self.job_durations_ms),
            "counters": dict(self.counters),
        }


class MetricsCollector:
    """Collects custom counters and builds ``JobMetrics`` from execution records."""

    def __init__(self) -> None:
        self._counters: dict[str, int] = {}

    def increment(self, name: str, value: int = 1) -> None:
        """Increment a named counter metric."""
        self._counters[name] = self._counters.get(name, 0) + value

    def get_counter(self, name: str, default: int = 0) -> int:
        """Return the current value of a counter metric."""
        return self._counters.get(name, default)

    def collect(self, records: dict[str, JobExecutionRecord]) -> JobMetrics:
        """Build a ``JobMetrics`` summary from ``JobManager`` execution records."""
        metrics = JobMetrics(total_jobs=len(records), counters=dict(self._counters))

        for name, record in records.items():
            if record.status == JobStatus.SUCCEEDED:
                metrics.succeeded += 1
            elif record.status == JobStatus.FAILED:
                metrics.failed += 1
            elif record.status == JobStatus.SKIPPED:
                metrics.skipped += 1

            if record.started_at and record.finished_at:
                start = datetime.fromisoformat(record.started_at)
                end = datetime.fromisoformat(record.finished_at)
                metrics.job_durations_ms[name] = round((end - start).total_seconds() * 1000, 3)

        return metrics
