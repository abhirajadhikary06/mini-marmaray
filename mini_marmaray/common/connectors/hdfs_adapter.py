"""Optional WebHDFS adapter for the HDFS connector protocol."""

from __future__ import annotations

from typing import Any, cast

from mini_marmaray.common.connectors.hdfs_connector import HDFSClientProtocol


class WebHDFSAdapter(HDFSClientProtocol):
    """Adapt an hdfscli WebHDFS/HttpFS client to ``HDFSClientProtocol``."""

    def __init__(self, client: Any) -> None:
        self._client = client

    def exists(self, path: str) -> bool:
        return self._client.status(path, strict=False) is not None

    def read_bytes(self, path: str) -> bytes:
        with self._client.read(path, encoding=None) as reader:
            return cast(bytes, reader.read())

    def write_bytes(self, path: str, data: bytes) -> None:
        with self._client.write(path, overwrite=True, encoding=None) as writer:
            writer.write(data)

    def rename(self, src_path: str, dst_path: str) -> None:
        if not self._client.rename(src_path, dst_path):
            raise OSError(f"WebHDFS failed to rename {src_path!r} to {dst_path!r}")


def create_webhdfs_client(
    url: str,
    *,
    user: str | None = None,
    **client_options: Any,
) -> WebHDFSAdapter:
    """Create an insecure hdfscli client; wrap a KerberosClient directly for Kerberos."""
    try:
        from hdfs import InsecureClient  # type: ignore[import-not-found, import-untyped]
    except ImportError as exc:
        raise ImportError(
            "hdfs is required for WebHDFS adapters; "
            "install with `pip install 'mini-marmaray[hdfs]'`"
        ) from exc

    return WebHDFSAdapter(InsecureClient(url, user=user, **client_options))
