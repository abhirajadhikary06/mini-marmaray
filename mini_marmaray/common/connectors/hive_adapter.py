"""Optional PyHive adapter for the Hive connector protocol."""

from __future__ import annotations

from typing import Any

from mini_marmaray.common.connectors.hive_connector import HiveClientProtocol


class PyHiveClientAdapter(HiveClientProtocol):
    """Adapt a PyHive DB-API connection to ``HiveClientProtocol``."""

    def __init__(self, connection: Any) -> None:
        self._connection = connection

    def execute_query(self, query: str) -> list[dict[str, Any]]:
        cursor = self._connection.cursor()
        try:
            cursor.execute(query)
            columns = [description[0] for description in (cursor.description or ())]
            return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
        finally:
            cursor.close()

    def execute_statement(self, statement: str) -> None:
        cursor = self._connection.cursor()
        try:
            cursor.execute(statement)
        finally:
            cursor.close()

    def close(self) -> None:
        """Close the underlying HiveServer2 connection."""
        self._connection.close()


def create_pyhive_client(
    *,
    host: str,
    port: int = 10000,
    username: str | None = None,
    database: str = "default",
    **connection_options: Any,
) -> PyHiveClientAdapter:
    """Create a PyHive HiveServer2 connection, forwarding authentication options."""
    try:
        from pyhive import hive  # type: ignore[import-not-found, import-untyped]
    except ImportError as exc:
        raise ImportError(
            "PyHive is required for Hive adapters; install with `pip install 'mini-marmaray[hive]'`"
        ) from exc

    connection = hive.Connection(
        host=host,
        port=port,
        username=username,
        database=database,
        **connection_options,
    )
    return PyHiveClientAdapter(connection)
