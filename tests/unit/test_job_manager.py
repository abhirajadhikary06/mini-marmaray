"""Unit tests for JobManager and job lifecycle management."""

from mini_marmaray.common.job import JobDag, JobManager, JobStatus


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
