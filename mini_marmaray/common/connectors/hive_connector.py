"""Hive source and sink connectors with a pluggable client protocol."""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from typing import Any, Protocol

from mini_marmaray.common.data.avro_payload import AvroPayload
from mini_marmaray.common.sinks.sink import ISink
from mini_marmaray.common.sources.source import ISource

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validate_identifier(name: str, label: str = "identifier") -> str:
    """Validate that ``name`` is a safe unquoted HiveQL identifier."""
    if not isinstance(name, str) or not _IDENTIFIER_RE.match(name):
        raise ValueError(
            f"Invalid {label} {name!r}: must start with a letter or underscore "
            "and contain only alphanumeric characters and underscores"
        )
    return name


class HiveClientProtocol(Protocol):
    """Minimal Hive client interface required by ``HiveSource`` and ``HiveSink``."""

    def execute_query(self, query: str) -> list[dict[str, Any]]:
        """Execute a read query and return rows as dictionaries."""
        ...

    def execute_statement(self, statement: str) -> None:
        """Execute a write/DDL statement (e.g., INSERT, CREATE, MSCK)."""
        ...


class HiveSource(ISource):
    """Reads records from a Hive table via SQL query."""

    def __init__(
        self,
        client: HiveClientProtocol,
        table: str,
        database: str = "default",
        columns: Sequence[str] | None = None,
        where: str | None = None,
        limit: int | None = None,
    ) -> None:
        if not table.strip():
            raise ValueError("table must be non-empty")
        if limit is not None and limit < 0:
            raise ValueError("limit must be non-negative")
        self._client = client
        self._database = _validate_identifier(database, "database")
        self._table = _validate_identifier(table, "table")
        self._columns = (
            [_validate_identifier(col, "column") for col in columns] if columns else None
        )
        if where is not None and (";" in where or "--" in where or "/*" in where):
            raise ValueError("where clause must not contain statement terminators or SQL comments")
        self._where = where
        self._limit = limit

    def build_query(self) -> str:
        """Build the HiveQL SELECT query for this source."""
        cols = ", ".join(self._columns) if self._columns else "*"
        query = f"SELECT {cols} FROM {self._database}.{self._table}"
        if self._where:
            query += f" WHERE {self._where}"
        if self._limit is not None:
            query += f" LIMIT {self._limit}"
        return query

    def get_data(self) -> list[AvroPayload]:
        """Execute the generated HiveQL query and return ``AvroPayload`` items."""
        return [AvroPayload(data=row) for row in self.read()]

    def read(self) -> list[dict[str, Any]]:
        """Execute the generated HiveQL query and return rows as dictionaries."""
        return self._client.execute_query(self.build_query())


def _format_sql_value(value: Any) -> str:
    """Format a Python scalar value as a HiveQL literal."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return str(value)
    escaped = str(value).replace("'", "''")
    return f"'{escaped}'"


class HiveSink(ISink):
    """Writes records into a Hive table via HiveQL INSERT."""

    def __init__(
        self,
        client: HiveClientProtocol,
        table: str,
        database: str = "default",
        overwrite: bool = False,
        partition: dict[str, Any] | None = None,
    ) -> None:
        if not table.strip():
            raise ValueError("table must be non-empty")
        self._client = client
        self._database = _validate_identifier(database, "database")
        self._table = _validate_identifier(table, "table")
        self._overwrite = overwrite
        self._partition = (
            {_validate_identifier(k, "partition key"): v for k, v in partition.items()}
            if partition
            else None
        )

    def build_insert_statement(self, data: list[dict[str, Any]]) -> str:
        """Build a HiveQL INSERT statement for a non-empty batch of records."""
        if not data:
            raise ValueError("Cannot build INSERT statement for empty data")

        columns = [_validate_identifier(col, "column") for col in data[0].keys()]
        verb = "INSERT OVERWRITE" if self._overwrite else "INSERT INTO"
        target = f"{verb} TABLE {self._database}.{self._table}"

        if self._partition:
            parts = ", ".join(
                f"{key}={_format_sql_value(val)}" for key, val in self._partition.items()
            )
            target += f" PARTITION ({parts})"

        col_list = ", ".join(columns)
        value_rows = [
            f"({', '.join(_format_sql_value(row.get(col)) for col in columns)})" for row in data
        ]
        return f"{target} ({col_list}) VALUES {', '.join(value_rows)}"

    def write(self, data: Iterable[AvroPayload | dict[str, Any]]) -> None:
        """Insert ``data`` into the target Hive table (no-op for empty batches)."""
        records = [record.data if isinstance(record, AvroPayload) else record for record in data]
        if not records:
            return
        statement = self.build_insert_statement(records)
        self._client.execute_statement(statement)
        