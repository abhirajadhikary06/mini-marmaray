"""Optional DuckDB source and sink connectors for local single-process pipelines."""

from __future__ import annotations

import re
from collections.abc import Iterable, Iterator, Sequence
from pathlib import Path
from typing import Any, Protocol, cast

from mini_marmaray.common.data.avro_payload import AvroPayload
from mini_marmaray.common.sinks.sink import ISink
from mini_marmaray.common.sources.source import ISource

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validate_identifier(name: str, label: str = "identifier") -> str:
    """Validate SQL schema/table/column identifiers to prevent SQL injection."""
    if not _IDENTIFIER_RE.match(name):
        raise ValueError(f"Invalid SQL {label}: {name!r}")
    return name


class DuckDBCursorProtocol(Protocol):
    """Minimal DuckDB cursor/result interface."""

    @property
    def description(self) -> Sequence[Any] | None: ...

    def fetchmany(self, size: int) -> list[tuple[Any, ...]]: ...

    def close(self) -> None: ...


class DuckDBConnectionProtocol(Protocol):
    """Minimal DuckDB connection interface."""

    def execute(
        self, query: str, parameters: Sequence[Any] | None = None
    ) -> DuckDBCursorProtocol: ...

    def executemany(
        self, query: str, parameters: Sequence[Sequence[Any]] | None = None
    ) -> DuckDBCursorProtocol: ...

    def close(self) -> None: ...


def normalize_db_path(database: str | Path | None) -> str:
    """Normalize ``None`` or ``":memory:"`` to DuckDB's in-memory identifier."""
    if database is None:
        return ":memory:"
    raw = str(database).strip()
    if not raw or raw == ":memory:":
        return ":memory:"
    return str(Path(raw))


def create_duckdb_connection(
    database: str | Path | None = None,
    *,
    read_only: bool = False,
) -> DuckDBConnectionProtocol:
    """Create a DuckDB connection using a lazy optional import."""
    try:
        import duckdb  # type: ignore[import-not-found]
    except ImportError as exc:
        raise ImportError(
            "duckdb is required for DuckDBSource/DuckDBSink; "
            "install with `pip install 'mini-marmaray[duckdb]'`"
        ) from exc

    db_target = normalize_db_path(database)
    if db_target == ":memory:":
        return cast(DuckDBConnectionProtocol, duckdb.connect(":memory:"))
    return cast(
        DuckDBConnectionProtocol,
        duckdb.connect(db_target, read_only=read_only),
    )


class DuckDBSource(ISource):
    """Reads rows from a DuckDB query or table as ``AvroPayload`` records."""

    def __init__(
        self,
        *,
        query: str | None = None,
        table: str | None = None,
        schema: str = "main",
        params: Sequence[Any] | None = None,
        database: str | Path | None = None,
        batch_size: int = 1000,
        connection: DuckDBConnectionProtocol | None = None,
        read_only: bool = False,
    ) -> None:
        if bool(query) == bool(table):
            raise ValueError("Provide exactly one of 'query' or 'table'")
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")

        self._schema = _validate_identifier(schema, "schema")
        self._table = _validate_identifier(table, "table") if table is not None else None
        self._query = query
        self._params = list(params) if params is not None else None
        self._database = normalize_db_path(database)
        self._batch_size = batch_size
        self._connection = connection
        self._read_only = read_only

    def _resolve_query(self) -> str:
        if self._query is not None:
            return self._query
        assert self._table is not None
        return f"SELECT * FROM {self._schema}.{self._table}"

    def _get_connection(self) -> tuple[DuckDBConnectionProtocol, bool]:
        if self._connection is not None:
            return self._connection, False
        return create_duckdb_connection(self._database, read_only=self._read_only), True

    def iter_chunks(self, chunk_size: int | None = None) -> Iterator[list[dict[str, Any]]]:
        """Yield bounded batches of row dicts from DuckDB."""
        size = chunk_size if chunk_size is not None else self._batch_size
        if size <= 0:
            raise ValueError("chunk_size must be positive")

        sql = self._resolve_query()
        conn, owns_conn = self._get_connection()
        cursor = conn.execute(sql, self._params)
        try:
            col_names = [desc[0] for desc in (cursor.description or ())]
            while True:
                rows = cursor.fetchmany(size)
                if not rows:
                    break
                yield [dict(zip(col_names, row, strict=False)) for row in rows]
        finally:
            if cursor is not conn:
                cursor.close()
            if owns_conn:
                conn.close()

    def iter_records(self) -> Iterator[dict[str, Any]]:
        """Yield row dicts lazily in bounded batches."""
        for batch in self.iter_chunks(self._batch_size):
            yield from batch

    def iter_data(self) -> Iterator[AvroPayload]:
        """Yield ``AvroPayload`` items with DuckDB source metadata."""
        source_label = self._table or "query"
        for record in self.iter_records():
            yield AvroPayload(
                data=record,
                metadata={
                    "engine": "duckdb",
                    "database": self._database,
                    "source": source_label,
                },
            )

    def read(self) -> list[dict[str, Any]]:
        """Read all rows into a list."""
        return list(self.iter_records())

    def get_data(self) -> list[AvroPayload]:
        """Read all rows as ``AvroPayload`` records."""
        return list(self.iter_data())


class DuckDBSink(ISink):
    """Writes records to DuckDB in bounded parameterized batches."""

    def __init__(
        self,
        table: str,
        *,
        schema: str = "main",
        columns: Sequence[str] | None = None,
        database: str | Path | None = None,
        batch_size: int = 1000,
        connection: DuckDBConnectionProtocol | None = None,
        create_table_if_missing: bool = False,
    ) -> None:
        self._table = _validate_identifier(table, "table")
        self._schema = _validate_identifier(schema, "schema")
        self._columns = (
            [_validate_identifier(col, "column") for col in columns] if columns else None
        )
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        self._database = normalize_db_path(database)
        self._batch_size = batch_size
        self._connection = connection
        self._create_table_if_missing = create_table_if_missing

    def _get_connection(self) -> tuple[DuckDBConnectionProtocol, bool]:
        if self._connection is not None:
            return self._connection, False
        return create_duckdb_connection(self._database, read_only=False), True

    def _ensure_table(
        self,
        conn: DuckDBConnectionProtocol,
        columns: list[str],
        sample_record: dict[str, Any],
    ) -> None:
        if not self._create_table_if_missing:
            return
        col_defs: list[str] = []
        for col in columns:
            val = sample_record.get(col)
            if isinstance(val, bool):
                sql_type = "BOOLEAN"
            elif isinstance(val, int):
                sql_type = "BIGINT"
            elif isinstance(val, float):
                sql_type = "DOUBLE"
            else:
                sql_type = "VARCHAR"
            col_defs.append(f"{col} {sql_type}")
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {self._schema}")
        conn.execute(
            f"CREATE TABLE IF NOT EXISTS {self._schema}.{self._table} ({', '.join(col_defs)})"
        )

    def _flush_batch(
        self,
        conn: DuckDBConnectionProtocol,
        columns: list[str],
        rows: list[tuple[Any, ...]],
    ) -> None:
        placeholders = ", ".join("?" for _ in columns)
        col_list = ", ".join(columns)
        sql = f"INSERT INTO {self._schema}.{self._table} ({col_list}) VALUES ({placeholders})"
        conn.executemany(sql, rows)

    def write(self, data: Iterable[AvroPayload | dict[str, Any]]) -> None:
        """Stream records into DuckDB in bounded batches."""
        conn, owns_conn = self._get_connection()
        columns = list(self._columns) if self._columns is not None else None
        initialized_table = False
        batch: list[tuple[Any, ...]] = []

        try:
            for item in data:
                record = item.data if isinstance(item, AvroPayload) else item
                if columns is None:
                    columns = [_validate_identifier(col, "column") for col in record.keys()]
                if not initialized_table:
                    self._ensure_table(conn, columns, record)
                    initialized_table = True

                batch.append(tuple(record.get(col) for col in columns))
                if len(batch) >= self._batch_size:
                    self._flush_batch(conn, columns, batch)
                    batch = []

            if batch and columns is not None:
                self._flush_batch(conn, columns, batch)
        finally:
            if owns_conn:
                conn.close()
