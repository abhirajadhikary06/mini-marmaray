"""Optional DataStax driver adapter for the Cassandra connector protocol."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from mini_marmaray.common.connectors.cassandra_connector import CassandraClientProtocol


class CassandraDriverAdapter(CassandraClientProtocol):
    """Adapt a DataStax driver session to ``CassandraClientProtocol``."""

    def __init__(self, session: Any, *, cluster: Any | None = None) -> None:
        self._session = session
        self._cluster = cluster

    def execute(
        self,
        query: str,
        parameters: Sequence[Any] | None = None,
    ) -> list[dict[str, Any]]:
        rows = self._session.execute(query, parameters)
        return [row._asdict() for row in rows]

    def close(self) -> None:
        """Close the session and the cluster created for it, if any."""
        try:
            self._session.shutdown()
        finally:
            if self._cluster is not None:
                self._cluster.shutdown()


def create_cassandra_client(
    *,
    contact_points: str | Sequence[str] = ("127.0.0.1",),
    port: int = 9042,
    keyspace: str | None = None,
    username: str | None = None,
    password: str | None = None,
    **cluster_options: Any,
) -> CassandraDriverAdapter:
    """Create a DataStax driver session, forwarding additional Cluster options."""
    try:
        from cassandra.auth import PlainTextAuthProvider  # type: ignore[import-not-found, import-untyped]
        from cassandra.cluster import Cluster  # type: ignore[import-not-found, import-untyped]
    except ImportError as exc:
        raise ImportError(
            "cassandra-driver is required for Cassandra adapters; "
            "install with `pip install 'mini-marmaray[cassandra]'`"
        ) from exc

    if (username is None) != (password is None):
        raise ValueError("username and password must be provided together")
    if username is not None:
        if "auth_provider" in cluster_options:
            raise ValueError("provide credentials or auth_provider, not both")
        cluster_options["auth_provider"] = PlainTextAuthProvider(username, password)

    points = [contact_points] if isinstance(contact_points, str) else list(contact_points)
    cluster = Cluster(contact_points=points, port=port, **cluster_options)
    try:
        session = cluster.connect(keyspace)
    except Exception:
        cluster.shutdown()
        raise
    return CassandraDriverAdapter(session, cluster=cluster)
