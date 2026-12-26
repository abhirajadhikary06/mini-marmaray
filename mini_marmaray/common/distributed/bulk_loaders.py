"""Distributed bulk-loading sinks for Cassandra and Hive."""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Literal

from mini_marmaray.common.distributed.contract import IDistributedSink

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

WriteMode = Literal["append", "overwrite", "errorifexists", "ignore"]
ConsistencyLevel = Literal["LOCAL_ONE", "ONE", "LOCAL_QUORUM", "QUORUM", "ALL"]

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def validate_identifier(name: str, field_name: str) -> str:
    """Validate a database, keyspace, table, column, or partition identifier."""
    if not isinstance(name, str) or not name.strip():
        raise ValueError(f"{field_name} must be non-empty")
    if not _IDENTIFIER_RE.match(name):
        raise ValueError(f"Invalid {field_name} {name!r}: must match [A-Za-z_][A-Za-z0-9_]*")
    return name


def validate_column_names(columns: Iterable[str], field_name: str = "column") -> tuple[str, ...]:
    """Validate a sequence of column or partition names and reject duplicates."""
    validated: list[str] = []
    seen: set[str] = set()
    for col in columns:
        cleaned = validate_identifier(col, field_name)
        if cleaned in seen:
            raise ValueError(f"Duplicate {field_name} {cleaned!r}")
        seen.add(cleaned)
        validated.append(cleaned)
    return tuple(validated)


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
        validate_identifier(self.keyspace, "keyspace")
        validate_identifier(self.table, "table")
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
        cols = getattr(dataframe, "columns", None)
        if cols is not None:
            validate_column_names(cols, "column")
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
        validate_identifier(self.database, "database")
        validate_identifier(self.table, "table")
        validate_column_names(self.partition_by, "partition_by column")

    @property
    def full_table_name(self) -> str:
        """Return ``database.table``."""
        return f"{self.database}.{self.table}"


class DistributedHiveBulkSink(IDistributedSink):
    """Bulk-loads a lazy DataFrame into a Hive table in parallel via Spark."""

    def __init__(self, config: HiveBulkConfig) -> None:
        self._config = config

    def write(self, dataframe: DataFrame) -> None:
        cols = getattr(dataframe, "columns", None)
        if cols is not None:
            validate_column_names(cols, "column")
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
