"""Apache Cassandra source and sink connectors with a pluggable client protocol."""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from typing import Any, Protocol

from mini_marmaray.common.data.avro_payload import AvroPayload
from mini_marmaray.common.sinks.sink import ISink
from mini_marmaray.common.sources.source import ISource

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validate_identifier(name: str, label: str = "identifier") -> str:
    """Validate that ``name`` is a safe unquoted CQL identifier."""
    if not isinstance(name, str) or not _IDENTIFIER_RE.match(name):
        raise ValueError(
            f"Invalid {label} {name!r}: must start with a letter or underscore "
            "and contain only alphanumeric characters and underscores"
        )
    return name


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
        where_params: Sequence[Any] | None = None,
        limit: int | None = None,
    ) -> None:
        if not keyspace.strip():
            raise ValueError("keyspace must be non-empty")
        if not table.strip():
            raise ValueError("table must be non-empty")
        if limit is not None and limit < 0:
            raise ValueError("limit must be non-negative")
        self._client = client
        self._keyspace = _validate_identifier(keyspace, "keyspace")
        self._table = _validate_identifier(table, "table")
        self._columns = (
            [_validate_identifier(col, "column") for col in columns] if columns else None
        )
        if where is not None and (";" in where or "--" in where or "/*" in where):
            raise ValueError("where clause must not contain statement terminators or CQL comments")
        self._where = where
        self._where_params = tuple(where_params) if where_params is not None else None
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
        """Execute the generated CQL SELECT query with optional bound parameters."""
        query = self.build_query()
        if self._where_params is not None:
            return self._client.execute(query, self._where_params)
        return self._client.execute(query)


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
        self._keyspace = _validate_identifier(keyspace, "keyspace")
        self._table = _validate_identifier(table, "table")
        self._ttl = ttl

    def build_insert_query(self, columns: Sequence[str]) -> str:
        """Build a parameterized CQL INSERT statement for ``columns``."""
        safe_cols = [_validate_identifier(col, "column") for col in columns]
        col_list = ", ".join(safe_cols)
        placeholders = ", ".join(["%s"] * len(safe_cols))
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
            