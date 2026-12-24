"""Unit tests for distributed data plane contracts."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pytest

from mini_marmaray.common.distributed import (
    DistributedDataset,
    IDistributedSink,
    IDistributedSource,
    IDistributedTransform,
    validate_required_columns,
)


@dataclass
class FakeDataFrame:
    columns: list[str]
    ops: list[str]


class FakeSource(IDistributedSource):
    def read(self) -> Any:
        return FakeDataFrame(columns=["id", "event", "dt"], ops=["read"])


class FakeTransform(IDistributedTransform):
    def transform(self, dataframe: Any) -> Any:
        return FakeDataFrame(columns=list(dataframe.columns), ops=[*dataframe.ops, "filter"])


class FakeSink(IDistributedSink):
    def __init__(self) -> None:
        self.written: Any = None

    def write(self, dataframe: Any) -> None:
        self.written = dataframe


def test_distributed_dataset_envelope_and_with_dataframe() -> None:
    df1 = FakeDataFrame(columns=["id", "dt"], ops=["read"])
    df2 = FakeDataFrame(columns=["id", "dt"], ops=["read", "select"])

    ds = DistributedDataset(name="events", dataframe=df1, partition_columns=("dt",))  # type: ignore[arg-type]
    updated = ds.with_dataframe(df2)  # type: ignore[arg-type]

    assert ds.name == "events"
    assert ds.partition_columns == ("dt",)
    assert updated.dataframe is df2
    assert ds.dataframe is df1


def test_distributed_dataset_rejects_empty_name() -> None:
    df = FakeDataFrame(columns=["id"], ops=[])
    with pytest.raises(ValueError, match="Dataset name must be non-empty"):
        DistributedDataset(name="   ", dataframe=df)  # type: ignore[arg-type]


def test_source_transform_sink_lazy_pipeline() -> None:
    source = FakeSource()
    transform = FakeTransform()
    sink = FakeSink()

    df = transform.transform(source.read())
    sink.write(df)

    assert sink.written is not None
    assert sink.written.ops == ["read", "filter"]


def test_validate_required_columns() -> None:
    df = FakeDataFrame(columns=["id", "event"], ops=[])
    validate_required_columns(df, ["id", "event"])  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="Missing required columns: dt"):
        validate_required_columns(df, ["id", "dt"])  # type: ignore[arg-type]
