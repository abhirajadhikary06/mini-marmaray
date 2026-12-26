"""Unit tests for distributed Cassandra and Hive bulk-loading sinks."""

from __future__ import annotations

from dataclasses import dataclass, field

import pytest

from mini_marmaray.common.distributed import (
    CassandraBulkConfig,
    DistributedCassandraBulkSink,
    DistributedHiveBulkSink,
    HiveBulkConfig,
)


@dataclass
class FakeWriter:
    fmt: str | None = None
    write_mode: str | None = None
    options: dict[str, str] = field(default_factory=dict)
    partitions: tuple[str, ...] = ()
    saved: bool = False
    saved_table: str | None = None
    inserted_table: str | None = None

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

    def save(self) -> None:
        self.saved = True

    def saveAsTable(self, name: str) -> None:
        self.saved_table = name

    def insertInto(self, name: str) -> None:
        self.inserted_table = name


@dataclass
class FakeDataFrame:
    writer: FakeWriter = field(default_factory=FakeWriter)

    @property
    def write(self) -> FakeWriter:
        return self.writer


def test_cassandra_bulk_sink_options() -> None:
    df = FakeDataFrame()
    config = CassandraBulkConfig(
        keyspace="analytics",
        table="user_events",
        batch_size_rows=2000,
        concurrent_writes=8,
        consistency_level="QUORUM",
        ttl_seconds=86400,
    )

    DistributedCassandraBulkSink(config).write(df)  # type: ignore[arg-type]
    assert df.writer.fmt == "org.apache.spark.sql.cassandra"
    assert df.writer.write_mode == "append"
    assert df.writer.saved is True
    assert df.writer.options["keyspace"] == "analytics"
    assert df.writer.options["table"] == "user_events"
    assert df.writer.options["spark.cassandra.output.batch.size.rows"] == "2000"
    assert df.writer.options["spark.cassandra.output.concurrent.writes"] == "8"
    assert df.writer.options["spark.cassandra.output.consistency.level"] == "QUORUM"
    assert df.writer.options["ttl"] == "86400"


def test_hive_bulk_sink_save_as_table_and_insert_into() -> None:
    df1 = FakeDataFrame()
    cfg1 = HiveBulkConfig(
        database="warehouse",
        table="events",
        mode="overwrite",
        partition_by=("dt",),
    )
    DistributedHiveBulkSink(cfg1).write(df1)  # type: ignore[arg-type]
    assert df1.writer.fmt == "parquet"
    assert df1.writer.options["compression"] == "zstd"
    assert df1.writer.partitions == ("dt",)
    assert df1.writer.saved_table == "warehouse.events"

    df2 = FakeDataFrame()
    cfg2 = HiveBulkConfig(database="warehouse", table="events", use_insert_into=True)
    DistributedHiveBulkSink(cfg2).write(df2)  # type: ignore[arg-type]
    assert df2.writer.inserted_table == "warehouse.events"


def test_bulk_loader_validation_errors() -> None:
    with pytest.raises(ValueError, match="keyspace must be non-empty"):
        CassandraBulkConfig(keyspace=" ", table="events")
    with pytest.raises(ValueError, match="batch_size_rows must be positive"):
        CassandraBulkConfig(keyspace="analytics", table="events", batch_size_rows=0)
    with pytest.raises(ValueError, match="database must be non-empty"):
        HiveBulkConfig(database="", table="events")


@pytest.mark.parametrize("bad_name", ["analytics; DROP", "my-keyspace", "1starts_digit", "a.b"])
def test_cassandra_rejects_invalid_names(bad_name: str) -> None:
    with pytest.raises(ValueError, match="Invalid"):
        CassandraBulkConfig(keyspace=bad_name, table="events")
    with pytest.raises(ValueError, match="Invalid"):
        CassandraBulkConfig(keyspace="analytics", table=bad_name)


@pytest.mark.parametrize("bad_name", ["db`drop", "events-tbl", "9col", "dt/part"])
def test_hive_rejects_invalid_names(bad_name: str) -> None:
    with pytest.raises(ValueError, match="Invalid"):
        HiveBulkConfig(database=bad_name, table="events")
    with pytest.raises(ValueError, match="Invalid"):
        HiveBulkConfig(database="warehouse", table=bad_name)
    with pytest.raises(ValueError, match="Invalid"):
        HiveBulkConfig(database="warehouse", table="events", partition_by=(bad_name,))


def test_bulk_loader_rejects_duplicate_partitions_and_invalid_df_columns() -> None:
    with pytest.raises(ValueError, match="Duplicate partition_by column"):
        HiveBulkConfig(database="warehouse", table="events", partition_by=("dt", "dt"))

    @dataclass
    class FakeDataFrameWithCols(FakeDataFrame):
        columns: list[str] = field(default_factory=lambda: ["id", "bad-col"])

    cfg = HiveBulkConfig(database="warehouse", table="events")
    with pytest.raises(ValueError, match="Invalid column"):
        DistributedHiveBulkSink(cfg).write(FakeDataFrameWithCols())  # type: ignore[arg-type]
