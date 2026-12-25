"""Unit tests for optional PostgreSQL source and sink connectors."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import pytest

from mini_marmaray.common.connectors.postgres_connector import (
    PostgresConfig,
    PostgresSink,
    PostgresSource,
)
from mini_marmaray.common.data.avro_payload import AvroPayload


class FakeCursor:
    def __init__(self, rows: list[tuple[Any, ...]], col_names: list[str]) -> None:
        self._rows = list(rows)
        self._col_names = col_names
        self._index = 0
        self.executed: list[tuple[str, Sequence[Any] | None]] = []
        self.executemany_calls: list[tuple[str, list[Sequence[Any]]]] = []
        self.closed = False

    @property
    def description(self) -> Sequence[Any]:
        return [(name,) for name in self._col_names]

    def execute(self, query: str, params: Sequence[Any] | None = None) -> None:
        self.executed.append((query, params))
        self._index = 0

    def executemany(self, query: str, params_seq: Sequence[Sequence[Any]]) -> None:
        self.executemany_calls.append((query, list(params_seq)))

    def fetchmany(self, size: int) -> list[tuple[Any, ...]]:
        if self._index >= len(self._rows):
            return []
        chunk = self._rows[self._index : self._index + size]
        self._index += size
        return chunk

    def close(self) -> None:
        self.closed = True


class FakeConnection:
    def __init__(self, cursor: FakeCursor) -> None:
        self._cursor = cursor
        self.commits = 0
        self.rollbacks = 0

    def cursor(self) -> FakeCursor:
        return self._cursor

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1


def test_postgres_source_incremental_batched_read() -> None:
    cursor = FakeCursor(
        rows=[(11, "alpha"), (12, "beta"), (13, "gamma")],
        col_names=["id", "name"],
    )
    conn = FakeConnection(cursor)
    source = PostgresSource(
        "events",
        columns=["id", "name"],
        cursor_column="id",
        last_cursor=10,
        batch_size=2,
        connection=conn,
    )

    chunks = list(source.iter_chunks())
    assert chunks == [
        [{"id": 11, "name": "alpha"}, {"id": 12, "name": "beta"}],
        [{"id": 13, "name": "gamma"}],
    ]
    assert source.latest_cursor == 13
    assert cursor.closed is True
    assert cursor.executed == [
        ("SELECT id, name FROM public.events WHERE id > %s ORDER BY id ASC", [10])
    ]


def test_postgres_sink_writes_parameterized_batches() -> None:
    cursor = FakeCursor(rows=[], col_names=[])
    conn = FakeConnection(cursor)
    sink = PostgresSink(
        "events",
        columns=["id", "name"],
        batch_size=2,
        connection=conn,
    )

    sink.write(
        [
            AvroPayload(data={"id": 1, "name": "a"}),
            {"id": 2, "name": "b"},
            {"id": 3, "name": "c"},
        ]
    )

    assert conn.commits == 2
    assert conn.rollbacks == 0
    assert len(cursor.executemany_calls) == 2
    sql, first_batch = cursor.executemany_calls[0]
    assert sql == "INSERT INTO public.events (id, name) VALUES (%s, %s)"
    assert first_batch == [(1, "a"), (2, "b")]


def test_postgres_rejects_unsafe_identifiers() -> None:
    cursor = FakeCursor(rows=[], col_names=[])
    conn = FakeConnection(cursor)

    with pytest.raises(ValueError, match="Invalid SQL table"):
        PostgresSource("events; DROP TABLE users;--", connection=conn)


def test_postgres_config_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATABASE_URL", "postgresql://user:pass@localhost:5432/app")
    cfg = PostgresConfig.from_env()
    assert cfg.dsn == "postgresql://user:pass@localhost:5432/app"
