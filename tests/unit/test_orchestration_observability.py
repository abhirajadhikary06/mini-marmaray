"""Unit tests for Phase 5 metrics, status tracking, and reporting."""

import json

from mini_marmaray.common.job import (
    JobDag,
    JobManager,
    JobReporter,
    JobStatus,
    MetricsCollector,
    StatusTracker,
)


def test_metrics_status_and_report_on_successful_run() -> None:
    collector = MetricsCollector()

    def ingest() -> None:
        collector.increment("records_read", 10)

    def load() -> None:
        collector.increment("records_written", 10)

    dag = JobDag()
    dag.add_job("ingest", ingest)
    dag.add_job("load", load, dependencies=["ingest"])

    manager = JobManager(dag)
    records = manager.run()
    metrics = collector.collect(records)
    tracker = StatusTracker()
    report = JobReporter().build_report("run-001", records, metrics, tracker)

    assert metrics.total_jobs == 2
    assert metrics.succeeded == 2
    assert metrics.failed == 0
    assert metrics.counters == {"records_read": 10, "records_written": 10}
    assert tracker.is_complete() is True
    assert tracker.has_failures() is False
    assert tracker.get_status("ingest") == JobStatus.SUCCEEDED
    assert report.overall_status == "succeeded"

    parsed = json.loads(report.to_json())
    assert parsed["run_id"] == "run-001"
    assert parsed["errors"] == {}


def test_report_captures_failure_and_skipped_jobs() -> None:
    def fail_step() -> None:
        raise RuntimeError("bad schema")

    dag = JobDag()
    dag.add_job("ingest", lambda: None)
    dag.add_job("validate", fail_step, dependencies=["ingest"])
    dag.add_job("load", lambda: None, dependencies=["validate"])

    records = JobManager(dag).run()
    metrics = MetricsCollector().collect(records)
    tracker = StatusTracker()
    report = JobReporter().build_report("run-002", records, metrics, tracker)

    assert tracker.has_failures() is True
    assert metrics.succeeded == 1
    assert metrics.failed == 1
    assert metrics.skipped == 1
    assert report.overall_status == "failed"
    assert report.errors == {"validate": "bad schema"}
    assert report.statuses["load"] == "skipped"
