"""Optional PostgreSQL source and sink connectors with batched, incremental I/O."""

from __future__ import annotations

import os
import re
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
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


class PostgresCursorProtocol(Protocol):
    """Minimal DB-API 2.0 cursor interface."""

    @property
    def description(self) -> Sequence[Any] | None: ...

    def execute(self, query: str, params: Sequence[Any] | None = None) -> Any: ...

    def executemany(self, query: str, params_seq: Sequence[Sequence[Any]]) -> Any: ...

    def fetchmany(self, size: int) -> list[tuple[Any, ...]]: ...

    def close(self) -> None: ...


class PostgresConnectionProtocol(Protocol):
    """Minimal DB-API 2.0 connection interface."""

    def cursor(self) -> PostgresCursorProtocol: ...

    def commit(self) -> None: ...

    def rollback(self) -> None: ...


@dataclass(frozen=True)
class PostgresConfig:
    """Configuration for connecting to PostgreSQL without hard-coded secrets."""

    dsn: str | None = None
    host: str | None = None
    port: int = 5432
    dbname: str | None = None
    user: str | None = None
    password: str | None = None

    @classmethod
    def from_env(cls) -> PostgresConfig:
        """Build configuration from standard PostgreSQL environment variables."""
        port_raw = os.getenv("PGPORT", "5432").strip()
        return cls(
            dsn=os.getenv("DATABASE_URL") or os.getenv("PG_DSN"),
            host=os.getenv("PGHOST"),
            port=int(port_raw) if port_raw else 5432,
            dbname=os.getenv("PGDATABASE"),
            user=os.getenv("PGUSER"),
            password=os.getenv("PGPASSWORD"),
        )


def create_postgres_connection(
    config: PostgresConfig | None = None,
) -> PostgresConnectionProtocol:
    """Create a psycopg v3 connection using lazy optional imports."""
    try:
        import psycopg  # type: ignore[import-not-found]
    except ImportError as exc:
        raise ImportError(
            "psycopg is required for PostgresSource/PostgresSink; "
            "install with `pip install 'mini-marmaray[postgres]'`"
        ) from exc

    cfg = config or PostgresConfig.from_env()
    if cfg.dsn:
        return cast(PostgresConnectionProtocol, psycopg.connect(cfg.dsn))
    return cast(
        PostgresConnectionProtocol,
        psycopg.connect(
            host=cfg.host,
            port=cfg.port,
            dbname=cfg.dbname,
            user=cfg.user,
            password=cfg.password,
        ),
    )


class PostgresSource(ISource):
    """Reads rows from PostgreSQL in bounded batches with optional incremental cursor."""

    def __init__(
        self,
        table: str,
        *,
        schema: str = "public",
        columns: Sequence[str] | None = None,
        cursor_column: str | None = None,
        last_cursor: Any = None,
        batch_size: int = 1000,
        connection: PostgresConnectionProtocol | None = None,
        config: PostgresConfig | None = None,
    ) -> None:
        self._schema = _validate_identifier(schema, "schema")
        self._table = _validate_identifier(table, "table")
        self._columns = (
            [_validate_identifier(col, "column") for col in columns] if columns else None
        )
        self._cursor_column = (
            _validate_identifier(cursor_column, "cursor_column") if cursor_column else None
        )
        if last_cursor is not None and self._cursor_column is None:
            raise ValueError("cursor_column is required when last_cursor is provided")
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        self._last_cursor = last_cursor
        self._batch_size = batch_size
        self._connection = connection
        self._config = config
        self._latest_cursor: Any = last_cursor

    @property
    def latest_cursor(self) -> Any:
        """Return the highest ``cursor_column`` value observed during the last read."""
        return self._latest_cursor

    def _get_connection(self) -> PostgresConnectionProtocol:
        if self._connection is None:
            self._connection = create_postgres_connection(self._config)
        return self._connection

    def _build_query(self) -> tuple[str, list[Any]]:
        select_cols = ", ".join(self._columns) if self._columns else "*"
        sql = f"SELECT {select_cols} FROM {self._schema}.{self._table}"
        params: list[Any] = []

        if self._cursor_column is not None and self._last_cursor is not None:
            sql += f" WHERE {self._cursor_column} > %s"
            params.append(self._last_cursor)
        if self._cursor_column is not None:
            sql += f" ORDER BY {self._cursor_column} ASC"

        return sql, params

    def iter_chunks(self, chunk_size: int | None = None) -> Iterator[list[dict[str, Any]]]:
        """Yield bounded batches of row dicts from PostgreSQL."""
        size = chunk_size if chunk_size is not None else self._batch_size
        if size <= 0:
            raise ValueError("chunk_size must be positive")

        sql, params = self._build_query()
        conn = self._get_connection()
        cursor = conn.cursor()
        try:
            cursor.execute(sql, params or None)
            col_names = [desc[0] for desc in (cursor.description or ())]
            while True:
                rows = cursor.fetchmany(size)
                if not rows:
                    break
                batch = [dict(zip(col_names, row, strict=False)) for row in rows]
                if self._cursor_column is not None:
                    self._latest_cursor = batch[-1][self._cursor_column]
                yield batch
        finally:
            cursor.close()

    def iter_records(self) -> Iterator[dict[str, Any]]:
        """Yield row dicts lazily using bounded server/cursor fetches."""
        for batch in self.iter_chunks(self._batch_size):
            yield from batch

    def iter_data(self) -> Iterator[AvroPayload]:
        """Yield ``AvroPayload`` items with PostgreSQL source metadata."""
        for record in self.iter_records():
            metadata: dict[str, Any] = {
                "schema": self._schema,
                "table": self._table,
            }
            if self._cursor_column is not None:
                metadata["cursor_column"] = self._cursor_column
                metadata["cursor_value"] = record.get(self._cursor_column)
            yield AvroPayload(data=record, metadata=metadata)

    def read(self) -> list[dict[str, Any]]:
        """Read all matching rows into a list."""
        return list(self.iter_records())

    def get_data(self) -> list[AvroPayload]:
        """Read all matching rows as ``AvroPayload`` items."""
        return list(self.iter_data())


class PostgresSink(ISink):
    """Writes records to PostgreSQL in bounded parameterized batches."""

    def __init__(
        self,
        table: str,
        *,
        schema: str = "public",
        columns: Sequence[str] | None = None,
        batch_size: int = 1000,
        connection: PostgresConnectionProtocol | None = None,
        config: PostgresConfig | None = None,
    ) -> None:
        self._schema = _validate_identifier(schema, "schema")
        self._table = _validate_identifier(table, "table")
        self._columns = (
            [_validate_identifier(col, "column") for col in columns] if columns else None
        )
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        self._batch_size = batch_size
        self._connection = connection
        self._config = config

    def _get_connection(self) -> PostgresConnectionProtocol:
        if self._connection is None:
            self._connection = create_postgres_connection(self._config)
        return self._connection

    def _flush_batch(
        self,
        conn: PostgresConnectionProtocol,
        columns: list[str],
        rows: list[tuple[Any, ...]],
    ) -> None:
        placeholders = ", ".join("%s" for _ in columns)
        col_list = ", ".join(columns)
        sql = f"INSERT INTO {self._schema}.{self._table} ({col_list}) VALUES ({placeholders})"

        cursor = conn.cursor()
        try:
            cursor.executemany(sql, rows)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()

    def write(self, data: Iterable[AvroPayload | dict[str, Any]]) -> None:
        """Stream records into PostgreSQL in bounded, committed batches."""
        conn = self._get_connection()
        columns = list(self._columns) if self._columns is not None else None
        batch: list[tuple[Any, ...]] = []

        for item in data:
            record = item.data if isinstance(item, AvroPayload) else item
            if columns is None:
                columns = [_validate_identifier(col, "column") for col in record.keys()]
            batch.append(tuple(record.get(col) for col in columns))

            if len(batch) >= self._batch_size:
                self._flush_batch(conn, columns, batch)
                batch = []

        if batch and columns is not None:
            self._flush_batch(conn, columns, batch)
