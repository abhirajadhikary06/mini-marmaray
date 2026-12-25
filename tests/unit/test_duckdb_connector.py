"""Unit tests for optional DuckDB source and sink connectors."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import pytest

from mini_marmaray.common.connectors.duckdb_connector import (
    DuckDBSink,
    DuckDBSource,
    normalize_db_path,
)
from mini_marmaray.common.data.avro_payload import AvroPayload


class FakeCursor:
    def __init__(self, rows: list[tuple[Any, ...]], col_names: list[str]) -> None:
        self._rows = list(rows)
        self._col_names = col_names
        self._index = 0
        self.closed = False

    @property
    def description(self) -> Sequence[Any]:
        return [(name,) for name in self._col_names]

    def fetchmany(self, size: int) -> list[tuple[Any, ...]]:
        if self._index >= len(self._rows):
            return []
        chunk = self._rows[self._index : self._index + size]
        self._index += size
        return chunk

    def close(self) -> None:
        self.closed = True


class FakeDuckDBConnection:
    def __init__(self) -> None:
        self.executed: list[tuple[str, Sequence[Any] | None]] = []
        self.executemany_calls: list[tuple[str, list[Sequence[Any]]]] = []
        self.rows: list[tuple[int, str]] = []
        self.closed = False

    def execute(self, query: str, parameters: Sequence[Any] | None = None) -> FakeCursor:
        self.executed.append((query, parameters))
        if query.startswith("SELECT"):
            return FakeCursor(self.rows, ["id", "name"])
        return FakeCursor([], [])

    def executemany(
        self, query: str, parameters: Sequence[Sequence[Any]] | None = None
    ) -> FakeCursor:
        batch = [tuple(r) for r in (parameters or [])]
        self.executemany_calls.append((query, batch))
        for row in batch:
            self.rows.append((int(row[0]), str(row[1])))
        return FakeCursor([], [])

    def close(self) -> None:
        self.closed = True


def test_duckdb_normalize_db_path(tmp_path) -> None:
    assert normalize_db_path(None) == ":memory:"
    assert normalize_db_path(":memory:") == ":memory:"
    assert normalize_db_path(tmp_path / "dev.duckdb").endswith("dev.duckdb")


def test_duckdb_sink_and_source_avro_payload_roundtrip() -> None:
    conn = FakeDuckDBConnection()
    sink = DuckDBSink(
        "users",
        columns=["id", "name"],
        batch_size=2,
        connection=conn,
        create_table_if_missing=True,
    )
    sink.write(
        [
            AvroPayload(data={"id": 1, "name": "alice"}),
            {"id": 2, "name": "bob"},
            {"id": 3, "name": "carol"},
        ]
    )

    assert len(conn.executemany_calls) == 2
    assert conn.executemany_calls[0][0] == "INSERT INTO main.users (id, name) VALUES (?, ?)"

    source = DuckDBSource(
        query="SELECT id, name FROM main.users WHERE id >= ?",
        params=[1],
        batch_size=2,
        connection=conn,
    )
    chunks = list(source.iter_chunks())
    assert len(chunks) == 2

    payloads = source.get_data()
    assert all(isinstance(p, AvroPayload) for p in payloads)
    assert payloads[0].metadata["engine"] == "duckdb"
    assert payloads[0].metadata["database"] == ":memory:"


def test_duckdb_source_keeps_injected_connection_open_between_reads() -> None:
    duckdb = pytest.importorskip("duckdb")
    conn = duckdb.connect(":memory:")
    try:
        conn.execute("CREATE TABLE events (id INTEGER)")
        conn.execute("INSERT INTO events VALUES (1), (2), (3)")
        source = DuckDBSource(table="events", connection=conn, batch_size=2)

        expected = [{"id": 1}, {"id": 2}, {"id": 3}]
        assert source.read() == expected
        assert source.read() == expected
    finally:
        conn.close()


def test_duckdb_source_requires_query_or_table_exclusively() -> None:
    conn = FakeDuckDBConnection()
    with pytest.raises(ValueError, match="exactly one"):
        DuckDBSource(connection=conn)
    with pytest.raises(ValueError, match="exactly one"):
        DuckDBSource(query="SELECT 1", table="users", connection=conn)
