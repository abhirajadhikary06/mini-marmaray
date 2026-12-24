"""Unit tests for distributed Parquet/Avro file and HDFS connectors."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import pytest

from mini_marmaray.common.distributed import (
    ColumnarStorageConfig,
    DistributedFileColumnarSink,
    DistributedFileColumnarSource,
    DistributedHDFSColumnarSink,
    DistributedHDFSColumnarSource,
    make_columnar_config,
)


@dataclass
class FakeReader:
    fmt: str | None = None
    options: dict[str, str] = field(default_factory=dict)
    loaded_path: str | None = None

    def format(self, source: str) -> FakeReader:
        self.fmt = source
        return self

    def option(self, key: str, value: str) -> FakeReader:
        self.options[key] = value
        return self

    def load(self, path: str) -> dict[str, Any]:
        self.loaded_path = path
        return {"path": path, "format": self.fmt, "options": dict(self.options)}


@dataclass
class FakeSpark:
    reader: FakeReader = field(default_factory=FakeReader)

    @property
    def read(self) -> FakeReader:
        return self.reader


@dataclass
class FakeWriter:
    fmt: str | None = None
    write_mode: str | None = None
    options: dict[str, str] = field(default_factory=dict)
    partitions: tuple[str, ...] = ()
    saved_path: str | None = None

    def format(self, source: str) -> FakeWriter:
        self.fmt = source
        return self

    def mode(self, save_mode: str) -> FakeWriter:
        self.write_mode = save_mode
        return self

    def option(self, key: str, value: str) -> FakeWriter:
        self.options[key] = value
        return self

    def partitionBy(self, *cols: str) -> FakeWriter:
        self.partitions = cols
        return self

    def save(self, path: str) -> None:
        self.saved_path = path


@dataclass
class FakeDataFrame:
    writer: FakeWriter = field(default_factory=FakeWriter)

    @property
    def write(self) -> FakeWriter:
        return self.writer


def test_file_columnar_source_and_sink_parquet_zstd() -> None:
    spark = FakeSpark()
    df = FakeDataFrame()
    config = make_columnar_config(
        path="/lake/events",
        file_format="parquet",
        compression="zstd",
        mode="append",
        partition_by=("dt", "region"),
    )

    DistributedFileColumnarSink(config).write(df)  # type: ignore[arg-type]
    assert df.writer.fmt == "parquet"
    assert df.writer.write_mode == "append"
    assert df.writer.options == {"compression": "zstd"}
    assert df.writer.partitions == ("dt", "region")
    assert df.writer.saved_path == "/lake/events"

    result: Any = DistributedFileColumnarSource(spark, config).read()
    assert result["format"] == "parquet"
    assert result["path"] == "/lake/events"


def test_hdfs_columnar_connectors_avro_snappy() -> None:
    spark = FakeSpark()
    df = FakeDataFrame()
    config = ColumnarStorageConfig(
        path="hdfs://namenode:9000/warehouse/events",
        file_format="avro",
        compression="snappy",
    )

    DistributedHDFSColumnarSink(config).write(df)  # type: ignore[arg-type]
    assert df.writer.fmt == "avro"
    assert df.writer.options == {"compression": "snappy"}
    assert df.writer.saved_path == "hdfs://namenode:9000/warehouse/events"

    result: Any = DistributedHDFSColumnarSource(spark, config).read()
    assert result["format"] == "avro"
    assert result["path"] == "hdfs://namenode:9000/warehouse/events"


def test_hdfs_columnar_rejects_relative_path() -> None:
    config = ColumnarStorageConfig(path="relative/path/events")
    with pytest.raises(ValueError, match="Expected HDFS URI or absolute path"):
        DistributedHDFSColumnarSink(config)
    with pytest.raises(ValueError, match="Expected HDFS URI or absolute path"):
        DistributedHDFSColumnarSource(FakeSpark(), config)
