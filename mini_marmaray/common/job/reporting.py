"""Structured reporting for completed or failed pipeline runs."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from mini_marmaray.common.job.job_manager import JobExecutionRecord
from mini_marmaray.common.job.metrics import JobMetrics
from mini_marmaray.common.job.status_tracker import StatusTracker


@dataclass(frozen=True)
class PipelineReport:
    """Structured report summarizing a pipeline run."""

    run_id: str
    overall_status: str
    generated_at: str
    statuses: dict[str, str]
    metrics: dict[str, Any]
    errors: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "overall_status": self.overall_status,
            "generated_at": self.generated_at,
            "statuses": dict(self.statuses),
            "metrics": dict(self.metrics),
            "errors": dict(self.errors),
        }

    def to_json(self) -> str:
        """Serialize the report to formatted JSON."""
        return json.dumps(self.to_dict(), indent=2, sort_keys=True)


class JobReporter:
    """Builds ``PipelineReport`` objects from execution records, metrics, and status."""

    def build_report(
        self,
        run_id: str,
        records: dict[str, JobExecutionRecord],
        metrics: JobMetrics,
        tracker: StatusTracker,
    ) -> PipelineReport:
        """Assemble a complete ``PipelineReport`` for the run."""
        tracker.sync_from_records(records)
        overall_status = "failed" if tracker.has_failures() else "succeeded"
        errors = {
            name: record.error for name, record in records.items() if record.error is not None
        }
        return PipelineReport(
            run_id=run_id,
            overall_status=overall_status,
            generated_at=datetime.now(UTC).isoformat(),
            statuses=tracker.snapshot(),
            metrics=metrics.to_dict(),
            errors=errors,
        )
