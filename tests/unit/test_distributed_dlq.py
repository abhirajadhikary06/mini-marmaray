"""Unit tests for distributed DLQ / quarantine routing."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import pytest

import mini_marmaray.common.distributed.dlq as dlq_module
from mini_marmaray.common.distributed import (
    DLQPolicy,
    DLQWriter,
    IDistributedSink,
    QuarantineRouter,
)


@dataclass
class FakeDataFrame:
    name: str
    filters: list[Any] = field(default_factory=list)
    columns: dict[str, Any] = field(default_factory=dict)

    def filter(self, condition: Any) -> FakeDataFrame:
        return FakeDataFrame(
            name=self.name,
            filters=[*self.filters, condition],
            columns=dict(self.columns),
        )

    def withColumn(self, col_name: str, col: Any) -> FakeDataFrame:
        return FakeDataFrame(
            name=self.name,
            filters=list(self.filters),
            columns={**self.columns, col_name: col},
        )


class FakeSink(IDistributedSink):
    def __init__(self) -> None:
        self.written: Any = None

    def write(self, dataframe: Any) -> None:
        self.written = dataframe


@dataclass(frozen=True)
class FakeColumn:
    operation: str
    arguments: tuple[Any, ...] = ()

    def __invert__(self) -> FakeColumn:
        return FakeColumn("not", (self,))


def test_quarantine_router_and_dlq_writer(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("pyspark")
    monkeypatch.setattr(
        dlq_module.F,
        "expr",
        lambda expression: FakeColumn("expr", (expression,)),
    )
    monkeypatch.setattr(
        dlq_module.F,
        "coalesce",
        lambda *arguments: FakeColumn("coalesce", arguments),
    )
    monkeypatch.setattr(
        dlq_module.F,
        "lit",
        lambda value: FakeColumn("literal", (value,)),
    )

    df = FakeDataFrame(name="events")
    policy = DLQPolicy(
        valid_condition="id IS NOT NULL AND amount >= 0",
        error_reason="invalid_event",
    )
    router = QuarantineRouter(policy)
    primary_sink = FakeSink()
    dlq_sink = FakeSink()

    result = DLQWriter(router, primary_sink, dlq_sink).route_and_write(df)  # type: ignore[arg-type]

    assert result.valid is primary_sink.written
    assert result.quarantined is dlq_sink.written
    assert len(primary_sink.written.filters) == 1
    assert len(dlq_sink.written.filters) == 1
    assert "_dlq_error_reason" in dlq_sink.written.columns


def test_dlq_policy_validation_errors() -> None:
    with pytest.raises(ValueError, match="valid_condition must be non-empty"):
        DLQPolicy(valid_condition="   ")
    with pytest.raises(ValueError, match="error_reason must be non-empty"):
        DLQPolicy(valid_condition="id IS NOT NULL", error_reason="")
    with pytest.raises(ValueError, match="error_column must be non-empty"):
        DLQPolicy(valid_condition="id IS NOT NULL", error_column=" ")


def test_quarantine_router_handles_valid_invalid_and_null_rows() -> None:
    pyspark_sql = pytest.importorskip("pyspark.sql")
    SparkSession = pyspark_sql.SparkSession

    spark = SparkSession.builder.master("local[1]").appName("test-distributed-dlq").getOrCreate()
    try:
        rows = [
            (1, 100),  # valid
            (2, -5),  # invalid (amount < 0)
            (None, 50),  # NULL id -> condition is NULL (unknown)
            (3, None),  # NULL amount -> condition is NULL (unknown)
        ]
        df = spark.createDataFrame(rows, ["id", "amount"])
        policy = DLQPolicy(
            valid_condition="id IS NOT NULL AND amount >= 0",
            error_reason="failed_amount_or_id_check",
        )
        result = QuarantineRouter(policy).split(df)

        valid_rows = [(r["id"], r["amount"]) for r in result.valid.collect()]
        quarantined_rows = [
            (r["id"], r["amount"], r["_dlq_error_reason"]) for r in result.quarantined.collect()
        ]

        assert valid_rows == [(1, 100)]
        assert sorted(quarantined_rows, key=lambda item: (item[0] is None, item[0] or -1)) == [
            (2, -5, "failed_amount_or_id_check"),
            (3, None, "failed_amount_or_id_check"),
            (None, 50, "failed_amount_or_id_check"),
        ]
    finally:
        spark.stop()
