"""Unit tests for distributed Iceberg, Hudi, and Delta Lake connectors."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import pytest

from mini_marmaray.common.distributed import (
    DistributedLakehouseSink,
    DistributedLakehouseSource,
    make_lakehouse_config,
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


def test_iceberg_incremental_read_and_merge_write() -> None:
    spark = FakeSpark()
    df = FakeDataFrame()
    config = make_lakehouse_config(
        table_path="/lake/iceberg/events",
        table_format="iceberg",
        write_mode="merge",
        primary_key_columns=("id",),
        partition_by=("dt",),
    )

    DistributedLakehouseSink(config).write(df)  # type: ignore[arg-type]
    assert df.writer.fmt == "iceberg"
    assert df.writer.options["write.format.default"] == "parquet"
    assert df.writer.partitions == ("dt",)

    result: Any = DistributedLakehouseSource(
        spark, config, read_mode="incremental", start_version="12345"
    ).read()
    assert result["options"]["start-snapshot-id"] == "12345"


def test_hudi_upsert_and_incremental_read() -> None:
    spark = FakeSpark()
    df = FakeDataFrame()
    config = make_lakehouse_config(
        table_path="/lake/hudi/events",
        table_format="hudi",
        table_name="events_hudi",
        write_mode="merge",
        primary_key_columns=("id",),
        precombine_column="updated_at",
    )

    DistributedLakehouseSink(config).write(df)  # type: ignore[arg-type]
    assert df.writer.options["hoodie.datasource.write.operation"] == "upsert"
    assert df.writer.options["hoodie.table.name"] == "events_hudi"

    result: Any = DistributedLakehouseSource(
        spark, config, read_mode="incremental", start_version="20261224000000"
    ).read()
    assert result["options"]["hoodie.datasource.query.type"] == "incremental"
    assert result["options"]["hoodie.datasource.read.begin.instanttime"] == "20261224000000"


def test_delta_incremental_read() -> None:
    spark = FakeSpark()
    config = make_lakehouse_config(table_path="/lake/delta/events", table_format="delta")
    result: Any = DistributedLakehouseSource(
        spark, config, read_mode="incremental", start_version="42"
    ).read()
    assert result["options"] == {"readChangeFeed": "true", "startingVersion": "42"}


def test_lakehouse_validation_errors() -> None:
    with pytest.raises(ValueError, match="primary_key_columns required"):
        make_lakehouse_config("/lake/x", table_format="delta", write_mode="merge")
    with pytest.raises(ValueError, match="table_name is required for Hudi"):
        make_lakehouse_config("/lake/x", table_format="hudi")
    with pytest.raises(ValueError, match="start_version is required"):
        config = make_lakehouse_config("/lake/x", table_format="iceberg")
        DistributedLakehouseSource(FakeSpark(), config, read_mode="incremental")
