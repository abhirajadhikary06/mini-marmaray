"""Apache Hudi source and sink connectors with a pluggable client protocol."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol

from mini_marmaray.common.data.avro_payload import AvroPayload
from mini_marmaray.common.sinks.sink import ISink
from mini_marmaray.common.sources.source import ISource

HudiOperation = Literal["upsert", "insert", "bulk_insert"]
HudiTableType = Literal["COPY_ON_WRITE", "MERGE_ON_READ"]


@dataclass(frozen=True)
class HudiWriteConfig:
    """Configuration options for writing records into a Hudi table."""

    table_name: str
    table_path: str
    record_key_field: str = "id"
    precombine_field: str = "updated_at"
    partition_path_field: str | None = None
    operation: HudiOperation = "upsert"
    table_type: HudiTableType = "COPY_ON_WRITE"
    extra_options: dict[str, str] = field(default_factory=dict)

    def to_options(self) -> dict[str, str]:
        """Convert config into standard Hudi Spark/client option keys."""
        options: dict[str, str] = {
            "hoodie.table.name": self.table_name,
            "hoodie.datasource.write.table.type": self.table_type,
            "hoodie.datasource.write.operation": self.operation,
            "hoodie.datasource.write.recordkey.field": self.record_key_field,
            "hoodie.datasource.write.precombine.field": self.precombine_field,
        }
        if self.partition_path_field:
            options["hoodie.datasource.write.partitionpath.field"] = self.partition_path_field
        options.update(self.extra_options)
        return options


class HudiClientProtocol(Protocol):
    """Minimal Hudi client interface required by ``HudiSource`` and ``HudiSink``."""

    def read_table(
        self,
        table_path: str,
        query_type: str = "snapshot",
        begin_instant: str | None = None,
    ) -> list[dict[str, Any]]:
        """Read records from a Hudi table path."""
        ...

    def write_records(
        self,
        table_path: str,
        records: list[dict[str, Any]],
        options: dict[str, str],
    ) -> None:
        """Write records to a Hudi table using the provided Hudi options."""
        ...


class HudiSource(ISource):
    """Reads snapshot or incremental records from a Hudi table."""

    def __init__(
        self,
        client: HudiClientProtocol,
        table_path: str,
        query_type: Literal["snapshot", "incremental"] = "snapshot",
        begin_instant: str | None = None,
    ) -> None:
        if not table_path.strip():
            raise ValueError("table_path must be non-empty")
        if query_type == "incremental" and not begin_instant:
            raise ValueError("begin_instant is required for incremental reads")
        self._client = client
        self._table_path = table_path
        self._query_type = query_type
        self._begin_instant = begin_instant

    def get_data(self) -> list[AvroPayload]:
        """Read records as ``AvroPayload`` items."""
        return [AvroPayload(data=record) for record in self.read()]

    def read(self) -> list[dict[str, Any]]:
        """Read and return records from the configured Hudi table."""
        return self._client.read_table(
            table_path=self._table_path,
            query_type=self._query_type,
            begin_instant=self._begin_instant,
        )


class HudiSink(ISink):
    """Writes records into a Hudi table."""

    def __init__(self, client: HudiClientProtocol, config: HudiWriteConfig) -> None:
        if not config.table_name.strip():
            raise ValueError("table_name must be non-empty")
        if not config.table_path.strip():
            raise ValueError("table_path must be non-empty")
        self._client = client
        self._config = config

    def write(self, data: Iterable[AvroPayload | dict[str, Any]]) -> None:
        """Write ``data`` to the target Hudi table (no-op for empty batches)."""
        records = [record.data if isinstance(record, AvroPayload) else record for record in data]
        if not records:
            return
        self._client.write_records(
            table_path=self._config.table_path,
            records=records,
            options=self._config.to_options(),
        )
