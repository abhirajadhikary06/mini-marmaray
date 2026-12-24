"""Distributed bulk-loading sinks for Cassandra and Hive."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Literal

from mini_marmaray.common.distributed.contract import IDistributedSink

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

WriteMode = Literal["append", "overwrite", "errorifexists", "ignore"]
ConsistencyLevel = Literal["LOCAL_ONE", "ONE", "LOCAL_QUORUM", "QUORUM", "ALL"]


@dataclass(frozen=True)
class CassandraBulkConfig:
    """Configuration for distributed Spark Cassandra Connector bulk writes."""

    keyspace: str
    table: str
    mode: WriteMode = "append"
    batch_size_rows: int = 1000
    concurrent_writes: int = 5
    consistency_level: ConsistencyLevel = "LOCAL_QUORUM"
    ttl_seconds: int | None = None
    extra_options: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.keyspace.strip():
            raise ValueError("keyspace must be non-empty")
        if not self.table.strip():
            raise ValueError("table must be non-empty")
        if self.batch_size_rows <= 0:
            raise ValueError("batch_size_rows must be positive")
        if self.concurrent_writes <= 0:
            raise ValueError("concurrent_writes must be positive")
        if self.ttl_seconds is not None and self.ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive")

    def to_writer_options(self) -> dict[str, str]:
        """Translate config into Spark Cassandra Connector writer options."""
        options: dict[str, str] = {
            "keyspace": self.keyspace,
            "table": self.table,
            "spark.cassandra.output.batch.size.rows": str(self.batch_size_rows),
            "spark.cassandra.output.concurrent.writes": str(self.concurrent_writes),
            "spark.cassandra.output.consistency.level": self.consistency_level,
        }
        if self.ttl_seconds is not None:
            options["ttl"] = str(self.ttl_seconds)
        options.update(self.extra_options)
        return options


class DistributedCassandraBulkSink(IDistributedSink):
    """Bulk-loads a lazy DataFrame into Cassandra via Spark Cassandra Connector."""

    FORMAT = "org.apache.spark.sql.cassandra"

    def __init__(self, config: CassandraBulkConfig) -> None:
        self._config = config

    def write(self, dataframe: DataFrame) -> None:
        writer = dataframe.write.format(self.FORMAT).mode(self._config.mode)
        for key, value in self._config.to_writer_options().items():
            writer = writer.option(key, value)
        writer.save()


@dataclass(frozen=True)
class HiveBulkConfig:
    """Configuration for distributed Spark Hive table bulk writes."""

    database: str
    table: str
    mode: WriteMode = "append"
    file_format: Literal["parquet", "orc", "avro"] = "parquet"
    compression: str = "zstd"
    partition_by: tuple[str, ...] = ()
    use_insert_into: bool = False
    extra_options: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.database.strip():
            raise ValueError("database must be non-empty")
        if not self.table.strip():
            raise ValueError("table must be non-empty")

    @property
    def full_table_name(self) -> str:
        """Return ``database.table``."""
        return f"{self.database}.{self.table}"


class DistributedHiveBulkSink(IDistributedSink):
    """Bulk-loads a lazy DataFrame into a Hive table in parallel via Spark."""

    def __init__(self, config: HiveBulkConfig) -> None:
        self._config = config

    def write(self, dataframe: DataFrame) -> None:
        writer = (
            dataframe.write.format(self._config.file_format)
            .mode(self._config.mode)
            .option("compression", self._config.compression)
        )
        for key, value in self._config.extra_options.items():
            writer = writer.option(key, value)
        if self._config.partition_by:
            writer = writer.partitionBy(*self._config.partition_by)
        if self._config.use_insert_into:
            writer.insertInto(self._config.full_table_name)
        else:
            writer.saveAsTable(self._config.full_table_name)
