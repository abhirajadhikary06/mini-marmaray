"""Unit tests for JobManager and job lifecycle management."""

import logging
import threading

import pytest

from mini_marmaray.common.job.job_dag import JobDag
from mini_marmaray.common.job.job_manager import JobManager, JobStatus


def test_job_manager_runs_dag_in_order_and_marks_succeeded() -> None:
    executed: list[str] = []
    dag = JobDag()
    dag.add_job("ingest", lambda: executed.append("ingest"))
    dag.add_job("transform", lambda: executed.append("transform"), dependencies=["ingest"])
    dag.add_job("load", lambda: executed.append("load"), dependencies=["transform"])

    manager = JobManager(dag)
    records = manager.run()

    assert executed == ["ingest", "transform", "load"]
    assert all(rec.status == JobStatus.SUCCEEDED for rec in records.values())
    assert all(
        rec.started_at is not None and rec.finished_at is not None for rec in records.values()
    )


def test_job_manager_skips_downstream_jobs_after_failure() -> None:
    executed: list[str] = []

    def fail_transform() -> None:
        executed.append("transform")
        raise RuntimeError("transform exploded")

    dag = JobDag()
    dag.add_job("ingest", lambda: executed.append("ingest"))
    dag.add_job("transform", fail_transform, dependencies=["ingest"])
    dag.add_job("load", lambda: executed.append("load"), dependencies=["transform"])

    manager = JobManager(dag)
    records = manager.run()

    assert executed == ["ingest", "transform"]
    assert records["ingest"].status == JobStatus.SUCCEEDED
    assert records["transform"].status == JobStatus.FAILED
    assert records["transform"].error == "transform exploded"
    assert records["load"].status == JobStatus.SKIPPED


def test_job_manager_timeout_marks_failed_and_skips_downstream() -> None:
    release_job = threading.Event()

    def slow_job() -> None:
        release_job.wait()

    dag = JobDag()
    dag.add_job("slow", slow_job)
    dag.add_job("after", lambda: None, dependencies=["slow"])

    manager = JobManager(dag, run_id="run-timeout", job_timeout_seconds=0.05)
    release_timer = threading.Timer(1.0, release_job.set)
    release_timer.start()
    try:
        records = manager.run()
        assert not release_job.is_set()
    finally:
        release_job.set()
        release_timer.cancel()

    assert records["slow"].status == JobStatus.FAILED
    assert "timed out" in (records["slow"].error or "")
    assert records["after"].status == JobStatus.SKIPPED


def test_job_manager_preserves_timeout_error_raised_by_job() -> None:
    def fail_with_timeout() -> None:
        raise TimeoutError("database read timed out")

    dag = JobDag()
    dag.add_job("read", fail_with_timeout)

    records = JobManager(dag, job_timeout_seconds=1.0).run()

    assert records["read"].status == JobStatus.FAILED
    assert records["read"].error == "database read timed out"


def test_job_manager_graceful_shutdown_and_redacted_logs(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)
    dag = JobDag()

    def failing_with_secret() -> None:
        raise RuntimeError("auth failed api_key=super-secret-123 Bearer abc.def.ghi")

    manager_holder: list[JobManager] = []

    def step1() -> None:
        manager_holder[0].request_shutdown()

    dag.add_job("step1", step1)
    dag.add_job("step2", failing_with_secret, dependencies=["step1"])

    manager = JobManager(dag, run_id="run-shutdown-01")
    manager_holder.append(manager)
    records = manager.run()

    assert records["step1"].status == JobStatus.SUCCEEDED
    assert records["step2"].status == JobStatus.SKIPPED
    assert "run-shutdown-01" in caplog.text


def test_job_manager_redacts_secrets_in_failure_record(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.ERROR)
    dag = JobDag()
    dag.add_job(
        "auth",
        lambda: (_ for _ in ()).throw(RuntimeError("db error password=hunter2 Bearer tok_999")),
    )

    manager = JobManager(dag, run_id="run-secret-01")
    records = manager.run()

    assert "hunter2" not in (records["auth"].error or "")
    assert "tok_999" not in (records["auth"].error or "")
    assert "run-secret-01" in caplog.text
    assert "hunter2" not in caplog.text
