"""Unit tests for CassandraSource and CassandraSink connectors."""

from collections.abc import Sequence
from typing import Any

import pytest

from mini_marmaray.common.connectors import CassandraSink, CassandraSource
from mini_marmaray.common.data.avro_payload import AvroPayload


class FakeCassandraClient:
    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self._rows = rows or []
        self.executed: list[tuple[str, Sequence[Any] | None]] = []

    def execute(
        self,
        query: str,
        parameters: Sequence[Any] | None = None,
    ) -> list[dict[str, Any]]:
        self.executed.append((query, parameters))
        return list(self._rows)


def test_cassandra_source_builds_cql_and_returns_rows() -> None:
    expected = [{"id": 1, "event": "click"}, {"id": 2, "event": "view"}]
    client = FakeCassandraClient(rows=expected)

    source = CassandraSource(
        client=client,
        keyspace="analytics",
        table="events",
        columns=["id", "event"],
        where="id = 1",
        limit=5,
    )
    rows = source.read()

    assert rows == expected
    assert client.executed == [
        ("SELECT id, event FROM analytics.events WHERE id = 1 LIMIT 5", None)
    ]


def test_cassandra_connector_supports_avro_payload_contract() -> None:
    expected = [{"id": 1, "event": "click"}]
    payloads = [AvroPayload(data=expected[0])]
    client = FakeCassandraClient(rows=expected)
    sink = CassandraSink(client=client, keyspace="analytics", table="events")

    sink.write(iter(payloads))

    assert client.executed[0] == (
        "INSERT INTO analytics.events (id, event) VALUES (%s, %s)",
        (1, "click"),
    )
    assert (
        CassandraSource(
            client=client,
            keyspace="analytics",
            table="events",
        ).get_data()
        == payloads
    )


def test_cassandra_sink_inserts_parameterized_rows_with_ttl() -> None:
    client = FakeCassandraClient()
    sink = CassandraSink(client=client, keyspace="analytics", table="events", ttl=3600)

    sink.write([{"id": 1, "event": "click"}, {"id": 2, "event": "view"}])

    expected_query = "INSERT INTO analytics.events (id, event) VALUES (%s, %s) USING TTL 3600"
    assert client.executed == [
        (expected_query, (1, "click")),
        (expected_query, (2, "view")),
    ]


def test_cassandra_sink_skips_empty_batch() -> None:
    client = FakeCassandraClient()
    CassandraSink(client=client, keyspace="analytics", table="events").write([])
    assert client.executed == []


def test_cassandra_validation_errors() -> None:
    client = FakeCassandraClient()
    with pytest.raises(ValueError, match="limit must be non-negative"):
        CassandraSource(client=client, keyspace="analytics", table="events", limit=-1)
    with pytest.raises(ValueError, match="ttl must be positive"):
        CassandraSink(client=client, keyspace="analytics", table="events", ttl=0)


def test_cassandra_source_supports_bound_where_params() -> None:
    expected = [{"id": 1, "event": "click"}]
    client = FakeCassandraClient(rows=expected)

    source = CassandraSource(
        client=client,
        keyspace="analytics",
        table="events",
        columns=["id", "event"],
        where="id = %s",
        where_params=(1,),
    )
    assert source.read() == expected
    assert client.executed == [
        ("SELECT id, event FROM analytics.events WHERE id = %s", (1,))
    ]


def test_cassandra_rejects_unsafe_identifiers_and_where() -> None:
    client = FakeCassandraClient()
    with pytest.raises(ValueError, match="Invalid keyspace"):
        CassandraSource(client=client, keyspace="analytics; DROP", table="events")
    with pytest.raises(ValueError, match="Invalid column"):
        CassandraSink(client=client, keyspace="analytics", table="events").build_insert_query(
            ["id", "bad col"]
        )
    with pytest.raises(ValueError, match="statement terminators"):
        CassandraSource(
            client=client,
            keyspace="analytics",
            table="events",
            where="id = 1 -- comment",
        )
