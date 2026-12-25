"""Live smoke test for DuckDBSource and DuckDBSink (in-memory and file-backed)."""

from __future__ import annotations

import tempfile
from pathlib import Path

from mini_marmaray.common.connectors.duckdb_connector import (
    DuckDBSink,
    DuckDBSource,
    create_duckdb_connection,
)
from mini_marmaray.common.data.avro_payload import AvroPayload


def _run_roundtrip(db_path: str | Path | None) -> None:
    conn = create_duckdb_connection(db_path)
    try:
        rows = [
            AvroPayload(data={"id": 1, "event": "signup", "amount": 0.0}),
            AvroPayload(data={"id": 2, "event": "order", "amount": 499.0}),
            AvroPayload(data={"id": 3, "event": "order", "amount": 1299.0}),
        ]

        sink = DuckDBSink(
            "smoke_events",
            columns=["id", "event", "amount"],
            batch_size=2,
            connection=conn,
            create_table_if_missing=True,
        )
        sink.write(rows)

        source = DuckDBSource(
            query="SELECT id, event, amount FROM main.smoke_events WHERE amount >= ? ORDER BY id",
            params=[400.0],
            batch_size=2,
            connection=conn,
        )
        payloads = source.get_data()
        assert [p.data for p in payloads] == [
            {"id": 2, "event": "order", "amount": 499.0},
            {"id": 3, "event": "order", "amount": 1299.0},
        ]
        assert all(p.metadata["engine"] == "duckdb" for p in payloads)

        chunks = list(
            DuckDBSource(
                table="smoke_events",
                batch_size=2,
                connection=conn,
            ).iter_chunks()
        )
        assert [len(c) for c in chunks] == [2, 1]
    finally:
        conn.close()


def main() -> None:
    _run_roundtrip(None)

    with tempfile.TemporaryDirectory() as tmp_dir:
        db_file = Path(tmp_dir) / "smoke.duckdb"
        _run_roundtrip(db_file)

    print("OK: DuckDBSink/DuckDBSource in-memory and file-backed smoke tests passed")


if __name__ == "__main__":
    main()
