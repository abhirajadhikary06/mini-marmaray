"""Runnable example showing DuckDBSink and DuckDBSource with AvroPayload."""

from __future__ import annotations

from mini_marmaray.common.connectors.duckdb_connector import (
    DuckDBSink,
    DuckDBSource,
    create_duckdb_connection,
)
from mini_marmaray.common.data.avro_payload import AvroPayload


def main() -> None:
    conn = create_duckdb_connection(None)  # in-memory DuckDB
    try:
        records = [
            AvroPayload(data={"id": 1, "event": "signup", "amount": 0.0}),
            AvroPayload(data={"id": 2, "event": "order", "amount": 499.0}),
            AvroPayload(data={"id": 3, "event": "order", "amount": 1299.0}),
        ]

        sink = DuckDBSink(
            table="events",
            columns=["id", "event", "amount"],
            batch_size=2,
            connection=conn,
            create_table_if_missing=True,
        )
        sink.write(records)

        source = DuckDBSource(
            query="SELECT id, event, amount FROM main.events WHERE amount >= ? ORDER BY id",
            params=[400.0],
            batch_size=2,
            connection=conn,
        )
        payloads = source.get_data()
        for item in payloads:
            print(item.data, item.metadata)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
