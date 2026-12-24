"""Distributed lakehouse table support for Iceberg, Hudi, and Delta Lake."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Literal

from mini_marmaray.common.distributed.contract import IDistributedSink, IDistributedSource
from mini_marmaray.common.distributed.storage import SparkSessionProtocol

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

LakehouseFormat = Literal["delta", "iceberg", "hudi"]
LakehouseWriteMode = Literal["append", "overwrite", "merge"]
LakehouseReadMode = Literal["snapshot", "incremental"]


@dataclass(frozen=True)
class LakehouseTableConfig:
    """Configuration for ACID lakehouse table reads and writes."""

    table_path: str
    table_format: LakehouseFormat = "iceberg"
    table_name: str | None = None
    write_mode: LakehouseWriteMode = "append"
    primary_key_columns: tuple[str, ...] = ()
    precombine_column: str | None = None
    partition_by: tuple[str, ...] = ()
    extra_options: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.table_path.strip():
            raise ValueError("table_path must be non-empty")
        if self.write_mode == "merge" and not self.primary_key_columns:
            raise ValueError("primary_key_columns required when write_mode='merge'")
        if self.table_format == "hudi" and not self.table_name:
            raise ValueError("table_name is required for Hudi tables")

    def to_writer_options(self) -> dict[str, str]:
        """Translate config into format-specific Spark DataFrameWriter options."""
        options: dict[str, str] = {}
        if self.table_format == "hudi":
            assert self.table_name is not None
            options["hoodie.table.name"] = self.table_name
            if self.primary_key_columns:
                options["hoodie.datasource.write.recordkey.field"] = ",".join(
                    self.primary_key_columns
                )
            if self.precombine_column:
                options["hoodie.datasource.write.precombine.field"] = self.precombine_column
            if self.partition_by:
                options["hoodie.datasource.write.partitionpath.field"] = ",".join(self.partition_by)
            options["hoodie.datasource.write.operation"] = (
                "upsert" if self.write_mode == "merge" else "insert"
            )
        elif self.table_format == "delta" and self.write_mode == "merge":
            options["mergeSchema"] = "true"
        elif self.table_format == "iceberg" and self.write_mode == "merge":
            options["write.format.default"] = "parquet"

        options.update(self.extra_options)
        return options


class DistributedLakehouseSource(IDistributedSource):
    """Reads snapshot or incremental changes lazily from Iceberg, Hudi, or Delta Lake."""

    def __init__(
        self,
        spark: SparkSessionProtocol,
        config: LakehouseTableConfig,
        read_mode: LakehouseReadMode = "snapshot",
        start_version: str | None = None,
    ) -> None:
        if read_mode == "incremental" and not start_version:
            raise ValueError("start_version is required for incremental reads")
        self._spark = spark
        self._config = config
        self._read_mode = read_mode
        self._start_version = start_version

    def _incremental_options(self) -> dict[str, str]:
        if self._read_mode != "incremental" or self._start_version is None:
            return {}
        if self._config.table_format == "delta":
            return {"readChangeFeed": "true", "startingVersion": self._start_version}
        if self._config.table_format == "iceberg":
            return {"start-snapshot-id": self._start_version}
        return {
            "hoodie.datasource.query.type": "incremental",
            "hoodie.datasource.read.begin.instanttime": self._start_version,
        }

    def read(self) -> DataFrame:
        reader = self._spark.read.format(self._config.table_format)
        for key, value in self._incremental_options().items():
            reader = reader.option(key, value)
        for key, value in self._config.extra_options.items():
            reader = reader.option(key, value)
        return reader.load(self._config.table_path)  # type: ignore[no-any-return]


class DistributedLakehouseSink(IDistributedSink):
    """Writes lazy DataFrames to Iceberg, Hudi, or Delta Lake with ACID commit options."""

    def __init__(self, config: LakehouseTableConfig) -> None:
        self._config = config

    def write(self, dataframe: DataFrame) -> None:
        spark_mode = "append" if self._config.write_mode == "merge" else self._config.write_mode
        writer = dataframe.write.format(self._config.table_format).mode(spark_mode)
        for key, value in self._config.to_writer_options().items():
            writer = writer.option(key, value)
        if self._config.partition_by:
            writer = writer.partitionBy(*self._config.partition_by)
        writer.save(self._config.table_path)


def make_lakehouse_config(
    table_path: str,
    table_format: LakehouseFormat = "iceberg",
    table_name: str | None = None,
    write_mode: LakehouseWriteMode = "append",
    primary_key_columns: tuple[str, ...] = (),
    precombine_column: str | None = None,
    partition_by: tuple[str, ...] = (),
) -> LakehouseTableConfig:
    """Convenience helper to construct a ``LakehouseTableConfig``."""
    return LakehouseTableConfig(
        table_path=table_path,
        table_format=table_format,
        table_name=table_name,
        write_mode=write_mode,
        primary_key_columns=primary_key_columns,
        precombine_column=precombine_column,
        partition_by=partition_by,
    )
