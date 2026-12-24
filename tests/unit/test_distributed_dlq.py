"""Unit tests for distributed DLQ / quarantine routing."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import pytest

from mini_marmaray.common.distributed import (
    DLQPolicy,
    DLQWriter,
    IDistributedSink,
    QuarantineRouter,
)


@dataclass
class FakeDataFrame:
    name: str
    filters: list[str] = field(default_factory=list)

    def filter(self, condition: str) -> FakeDataFrame:
        return FakeDataFrame(name=self.name, filters=[*self.filters, condition])


class FakeSink(IDistributedSink):
    def __init__(self) -> None:
        self.written: Any = None

    def write(self, dataframe: Any) -> None:
        self.written = dataframe


def test_quarantine_router_and_dlq_writer() -> None:
    df = FakeDataFrame(name="events")
    policy = DLQPolicy(valid_condition="id IS NOT NULL AND amount >= 0")
    router = QuarantineRouter(policy)
    primary_sink = FakeSink()
    dlq_sink = FakeSink()

    result = DLQWriter(router, primary_sink, dlq_sink).route_and_write(df)  # type: ignore[arg-type]

    assert result.valid is primary_sink.written
    assert result.quarantined is dlq_sink.written
    assert primary_sink.written.filters == ["id IS NOT NULL AND amount >= 0"]
    assert dlq_sink.written.filters == ["NOT (id IS NOT NULL AND amount >= 0)"]


def test_dlq_policy_validation_errors() -> None:
    with pytest.raises(ValueError, match="valid_condition must be non-empty"):
        DLQPolicy(valid_condition="   ")
    with pytest.raises(ValueError, match="error_reason must be non-empty"):
        DLQPolicy(valid_condition="id IS NOT NULL", error_reason="")
