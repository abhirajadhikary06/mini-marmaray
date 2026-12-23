"""Unit tests for JobDag ordering and validation."""

import pytest

from mini_marmaray.common.job import JobDag


def test_execution_order_respects_dependencies() -> None:
    dag = JobDag()
    noop = lambda: None  # noqa: E731

    dag.add_job("load", noop, dependencies=["transform"])
    dag.add_job("ingest", noop)
    dag.add_job("transform", noop, dependencies=["ingest"])

    order = [node.name for node in dag.get_execution_order()]
    assert order == ["ingest", "transform", "load"]


def test_missing_dependency_raises_value_error() -> None:
    dag = JobDag()
    dag.add_job("load", lambda: None, dependencies=["unknown_job"])

    with pytest.raises(ValueError, match="missing dependencies"):
        dag.get_execution_order()


def test_cycle_detection_raises_value_error() -> None:
    dag = JobDag()
    noop = lambda: None  # noqa: E731

    dag.add_job("a", noop, dependencies=["b"])
    dag.add_job("b", noop, dependencies=["a"])

    with pytest.raises(ValueError, match="Cycle detected"):
        dag.get_execution_order()
