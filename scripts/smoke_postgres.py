"""Live smoke test for PostgresSource and PostgresSink against local PostgreSQL."""

from __future__ import annotations

import os

import psycopg

from mini_marmaray.common.connectors.postgres_connector import (
    PostgresConfig,
    PostgresSink,
    PostgresSource,
)


def main() -> None:
    config = PostgresConfig(
        host=os.getenv("PGHOST", "localhost"),
        port=int(os.getenv("PGPORT", "5432")),
        dbname=os.getenv("PGDATABASE", "mini_marmaray_smoke"),
        user=os.getenv("PGUSER", "postgres"),
        password=os.getenv("PGPASSWORD", "postgres"),
    )

    with psycopg.connect(
        host=config.host,
        port=config.port,
        dbname=config.dbname,
        user=config.user,
        password=config.password,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS public.smoke_events (
                    id INTEGER PRIMARY KEY,
                    event TEXT NOT NULL
                )
                """
            )
            cur.execute("TRUNCATE TABLE public.smoke_events")
        conn.commit()

        sink = PostgresSink(
            "smoke_events",
            columns=["id", "event"],
            batch_size=2,
            connection=conn,
        )
        sink.write(
            [
                {"id": 1, "event": "click"},
                {"id": 2, "event": "view"},
                {"id": 3, "event": "purchase"},
            ]
        )

        # Full batched read
        full_source = PostgresSource(
            "smoke_events",
            columns=["id", "event"],
            cursor_column="id",
            batch_size=2,
            connection=conn,
        )
        all_rows = list(full_source.iter_records())
        assert all_rows == [
            {"id": 1, "event": "click"},
            {"id": 2, "event": "view"},
            {"id": 3, "event": "purchase"},
        ], f"Unexpected rows: {all_rows}"

        # Incremental read from cursor 1
        inc_source = PostgresSource(
            "smoke_events",
            columns=["id", "event"],
            cursor_column="id",
            last_cursor=1,
            batch_size=2,
            connection=conn,
        )
        inc_rows = list(inc_source.iter_records())
        assert inc_rows == [
            {"id": 2, "event": "view"},
            {"id": 3, "event": "purchase"},
        ], f"Unexpected incremental rows: {inc_rows}"
        assert inc_source.latest_cursor == 3

        with conn.cursor() as cur:
            cur.execute("DROP TABLE IF EXISTS public.smoke_events")
        conn.commit()

    print("OK: PostgresSink/PostgresSource round-trip and incremental read passed")


if __name__ == "__main__":
    main()
