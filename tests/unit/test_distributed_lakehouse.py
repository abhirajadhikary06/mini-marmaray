"""Unit tests for distributed Iceberg, Hudi, and Delta Lake connectors."""

from __future__ import annotations

import sys
import types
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
class FakeCatalog:
    existing_tables: set[str] = field(default_factory=set)

    def tableExists(self, name: str) -> bool:
        return name in self.existing_tables


@dataclass
class FakeSpark:
    reader: FakeReader = field(default_factory=FakeReader)
    catalog: FakeCatalog = field(default_factory=FakeCatalog)
    executed_sql: list[str] = field(default_factory=list)
    temp_views: dict[str, Any] = field(default_factory=dict)

    @property
    def read(self) -> FakeReader:
        return self.reader

    def sql(self, query: str) -> None:
        self.executed_sql.append(query)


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
    rows: list[tuple[Any, ...]] = field(default_factory=list)
    writer: FakeWriter = field(default_factory=FakeWriter)
    sparkSession: FakeSpark | None = None

    @property
    def write(self) -> FakeWriter:
        return self.writer

    def dropDuplicates(self, cols: list[str]) -> FakeDataFrame:
        seen: set[Any] = set()
        deduped: list[tuple[Any, ...]] = []
        for row in self.rows:
            key = row[0]
            if key not in seen:
                seen.add(key)
                deduped.append(row)
        return FakeDataFrame(rows=deduped, writer=self.writer, sparkSession=self.sparkSession)

    def createOrReplaceTempView(self, name: str) -> None:
        if self.sparkSession is None:
            raise AssertionError("SparkSession is required to register a temporary view")
        self.sparkSession.temp_views[name] = self.rows

    def alias(self, name: str) -> FakeDataFrame:
        return self


class FakeMergeBuilder:
    def __init__(self, state: dict[str, Any]) -> None:
        self._state = state

    def whenMatchedUpdateAll(self) -> FakeMergeBuilder:
        self._state["matched_update_all"] = True
        return self

    def whenNotMatchedInsertAll(self) -> FakeMergeBuilder:
        self._state["not_matched_insert_all"] = True
        return self

    def execute(self) -> None:
        self._state["executed"] = True


class FakeDeltaTarget:
    def __init__(self, state: dict[str, Any]) -> None:
        self._state = state

    def alias(self, name: str) -> FakeDeltaTarget:
        self._state["target_alias"] = name
        return self

    def merge(self, source: Any, condition: str) -> FakeMergeBuilder:
        self._state["merge_source"] = source
        self._state["merge_condition"] = condition
        return FakeMergeBuilder(self._state)


def test_iceberg_incremental_read_and_merge_write() -> None:
    spark = FakeSpark(catalog=FakeCatalog(existing_tables={"events_iceberg"}))
    df = FakeDataFrame(
        rows=[(1, "v1"), (1, "v1"), (2, "v2_updated"), (3, "v3_new")],
        sparkSession=spark,
    )
    config = make_lakehouse_config(
        table_path="/lake/iceberg/events",
        table_format="iceberg",
        table_name="events_iceberg",
        write_mode="merge",
        primary_key_columns=("id",),
        partition_by=("dt",),
    )

    DistributedLakehouseSink(config, spark=spark).write(df)  # type: ignore[arg-type]
    assert len(spark.executed_sql) == 1
    assert "MERGE INTO events_iceberg AS target" in spark.executed_sql[0]
    assert "ON target.id = source.id" in spark.executed_sql[0]
    assert spark.temp_views["_mini_marmaray_merge_source"] == [
        (1, "v1"),
        (2, "v2_updated"),
        (3, "v3_new"),
    ]

    result: Any = DistributedLakehouseSource(
        spark, config, read_mode="incremental", start_version="12345"
    ).read()
    assert result["options"]["start-snapshot-id"] == "12345"


def test_delta_merge_updates_and_deduplicates_records(monkeypatch: pytest.MonkeyPatch) -> None:
    merge_state: dict[str, Any] = {}
    delta_mod = types.ModuleType("delta")
    delta_tables_mod = types.ModuleType("delta.tables")

    class FakeDeltaTable:
        @staticmethod
        def isDeltaTable(spark: Any, path: str) -> bool:
            return True

        @staticmethod
        def forPath(spark: Any, path: str) -> FakeDeltaTarget:
            merge_state["path"] = path
            return FakeDeltaTarget(merge_state)

    delta_tables_mod.DeltaTable = FakeDeltaTable  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "delta", delta_mod)
    monkeypatch.setitem(sys.modules, "delta.tables", delta_tables_mod)

    spark = FakeSpark()
    df = FakeDataFrame(
        rows=[(1, "dup"), (1, "dup"), (2, "updated")],
        sparkSession=spark,
    )
    config = make_lakehouse_config(
        table_path="/lake/delta/events",
        table_format="delta",
        write_mode="merge",
        primary_key_columns=("id",),
    )

    DistributedLakehouseSink(config, spark=spark).write(df)  # type: ignore[arg-type]
    assert merge_state["path"] == "/lake/delta/events"
    assert merge_state["merge_condition"] == "target.id = source.id"
    assert merge_state["matched_update_all"] is True
    assert merge_state["not_matched_insert_all"] is True
    assert merge_state["executed"] is True
    assert merge_state["merge_source"].rows == [(1, "dup"), (2, "updated")]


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
    with pytest.raises(ValueError, match="Invalid SQL primary_key_column"):
        make_lakehouse_config(
            "/lake/x",
            table_format="delta",
            write_mode="merge",
            primary_key_columns=("id; DROP TABLE users",),
        )
    with pytest.raises(ValueError, match="start_version is required"):
        config = make_lakehouse_config("/lake/x", table_format="iceberg")
        DistributedLakehouseSource(FakeSpark(), config, read_mode="incremental")
