"""Unit tests for HiveSource and HiveSink connectors."""

from typing import Any

import pytest

from mini_marmaray.common.connectors import HiveSink, HiveSource
from mini_marmaray.common.data.avro_payload import AvroPayload


class FakeHiveClient:
    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self._rows = rows or []
        self.queries: list[str] = []
        self.statements: list[str] = []

    def execute_query(self, query: str) -> list[dict[str, Any]]:
        self.queries.append(query)
        return list(self._rows)

    def execute_statement(self, statement: str) -> None:
        self.statements.append(statement)


def test_hive_source_builds_query_and_returns_rows() -> None:
    expected = [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}]
    client = FakeHiveClient(rows=expected)

    source = HiveSource(
        client=client,
        database="analytics",
        table="events",
        columns=["id", "name"],
        where="id >= 1",
        limit=10,
    )
    rows = source.read()

    assert rows == expected
    assert client.queries == ["SELECT id, name FROM analytics.events WHERE id >= 1 LIMIT 10"]


def test_hive_connector_supports_avro_payload_contract() -> None:
    expected = [{"id": 1, "name": "alpha"}]
    payloads = [AvroPayload(data=expected[0])]
    client = FakeHiveClient(rows=expected)

    HiveSink(client=client, table="events").write(iter(payloads))

    assert client.statements == ["INSERT INTO TABLE default.events (id, name) VALUES (1, 'alpha')"]
    assert HiveSource(client=client, table="events").get_data() == payloads


def test_hive_sink_builds_insert_with_partition_and_overwrite() -> None:
    client = FakeHiveClient()
    sink = HiveSink(
        client=client,
        database="analytics",
        table="events",
        overwrite=True,
        partition={"dt": "2026-12-23"},
    )

    sink.write(
        [
            {"id": 1, "name": "alpha", "active": True},
            {"id": 2, "name": "o'brien", "active": False},
        ]
    )

    assert client.statements == [
        "INSERT OVERWRITE TABLE analytics.events PARTITION (dt='2026-12-23') "
        "(id, name, active) VALUES (1, 'alpha', TRUE), (2, 'o''brien', FALSE)"
    ]


def test_hive_sink_skips_empty_batch() -> None:
    client = FakeHiveClient()
    HiveSink(client=client, table="events").write([])
    assert client.statements == []


def test_hive_source_validates_limit() -> None:
    client = FakeHiveClient()
    with pytest.raises(ValueError, match="limit must be non-negative"):
        HiveSource(client=client, table="events", limit=-1)


def test_hive_rejects_unsafe_identifiers_and_where() -> None:
    client = FakeHiveClient()
    with pytest.raises(ValueError, match="Invalid table"):
        HiveSource(client=client, table="events; DROP TABLE users")
    with pytest.raises(ValueError, match="Invalid column"):
        HiveSource(client=client, table="events", columns=["id", "name; --"])
    with pytest.raises(ValueError, match="statement terminators"):
        HiveSource(client=client, table="events", where="id = 1; DROP TABLE events")
    with pytest.raises(ValueError, match="Invalid partition key"):
        HiveSink(client=client, table="events", partition={"dt; DROP": "2026-12-23"})
