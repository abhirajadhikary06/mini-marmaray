"""Apache Cassandra source and sink connectors with a pluggable client protocol."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Any, Protocol

from mini_marmaray.common.data.avro_payload import AvroPayload
from mini_marmaray.common.sinks.sink import ISink
from mini_marmaray.common.sources.source import ISource


class CassandraClientProtocol(Protocol):
    """Minimal Cassandra session interface required by ``CassandraSource`` and ``CassandraSink``."""

    def execute(
        self,
        query: str,
        parameters: Sequence[Any] | None = None,
    ) -> list[dict[str, Any]]:
        """Execute a CQL query or statement and return rows as dictionaries."""
        ...


class CassandraSource(ISource):
    """Reads records from a Cassandra table via CQL SELECT."""

    def __init__(
        self,
        client: CassandraClientProtocol,
        keyspace: str,
        table: str,
        columns: Sequence[str] | None = None,
        where: str | None = None,
        limit: int | None = None,
    ) -> None:
        if not keyspace.strip():
            raise ValueError("keyspace must be non-empty")
        if not table.strip():
            raise ValueError("table must be non-empty")
        if limit is not None and limit < 0:
            raise ValueError("limit must be non-negative")
        self._client = client
        self._keyspace = keyspace
        self._table = table
        self._columns = list(columns) if columns else None
        self._where = where
        self._limit = limit

    def build_query(self) -> str:
        """Build the CQL SELECT query for this source."""
        cols = ", ".join(self._columns) if self._columns else "*"
        query = f"SELECT {cols} FROM {self._keyspace}.{self._table}"
        if self._where:
            query += f" WHERE {self._where}"
        if self._limit is not None:
            query += f" LIMIT {self._limit}"
        return query

    def get_data(self) -> list[AvroPayload]:
        """Execute the generated CQL SELECT query and return ``AvroPayload`` items."""
        return [AvroPayload(data=row) for row in self.read()]

    def read(self) -> list[dict[str, Any]]:
        """Execute the generated CQL SELECT query and return rows as dictionaries."""
        return self._client.execute(self.build_query())


class CassandraSink(ISink):
    """Writes records into a Cassandra table via parameterized CQL INSERT."""

    def __init__(
        self,
        client: CassandraClientProtocol,
        keyspace: str,
        table: str,
        ttl: int | None = None,
    ) -> None:
        if not keyspace.strip():
            raise ValueError("keyspace must be non-empty")
        if not table.strip():
            raise ValueError("table must be non-empty")
        if ttl is not None and ttl <= 0:
            raise ValueError("ttl must be positive")
        self._client = client
        self._keyspace = keyspace
        self._table = table
        self._ttl = ttl

    def build_insert_query(self, columns: Sequence[str]) -> str:
        """Build a parameterized CQL INSERT statement for ``columns``."""
        col_list = ", ".join(columns)
        placeholders = ", ".join(["%s"] * len(columns))
        query = f"INSERT INTO {self._keyspace}.{self._table} ({col_list}) VALUES ({placeholders})"
        if self._ttl is not None:
            query += f" USING TTL {self._ttl}"
        return query

    def write(self, data: Iterable[AvroPayload | dict[str, Any]]) -> None:
        """Insert ``data`` into the target Cassandra table (no-op for empty batches)."""
        records = [record.data if isinstance(record, AvroPayload) else record for record in data]
        if not records:
            return
        columns = list(records[0].keys())
        query = self.build_insert_query(columns)
        for record in records:
            params = tuple(record.get(col) for col in columns)
            self._client.execute(query, params)
