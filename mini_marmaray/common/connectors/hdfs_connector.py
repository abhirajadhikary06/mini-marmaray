"""HDFS source and sink connectors with a pluggable client protocol."""

from __future__ import annotations

import json
from collections.abc import Iterable
from typing import Any, Protocol

from mini_marmaray.common.data.avro_payload import AvroPayload
from mini_marmaray.common.sinks.sink import ISink
from mini_marmaray.common.sources.source import ISource


class HDFSClientProtocol(Protocol):
    """Minimal HDFS client interface required by ``HDFSSource`` and ``HDFSSink``."""

    def exists(self, path: str) -> bool:
        """Return True if ``path`` exists in HDFS."""
        ...

    def read_bytes(self, path: str) -> bytes:
        """Read and return the raw bytes at ``path``."""
        ...

    def write_bytes(self, path: str, data: bytes) -> None:
        """Write raw bytes to ``path`` (creating parent directories if needed)."""
        ...

    def rename(self, src_path: str, dst_path: str) -> None:
        """Atomically rename/move ``src_path`` to ``dst_path``."""
        ...


class HDFSSource(ISource):
    """Reads JSON Lines records from an HDFS path."""

    def __init__(
        self,
        client: HDFSClientProtocol,
        path: str,
        offset: int = 0,
        limit: int | None = None,
    ) -> None:
        if offset < 0:
            raise ValueError("offset must be non-negative")
        if limit is not None and limit < 0:
            raise ValueError("limit must be non-negative")
        self._client = client
        self._path = path
        self._offset = offset
        self._limit = limit

    def get_data(self) -> list[AvroPayload]:
        """Read records as ``AvroPayload`` items."""
        return [AvroPayload(data=record) for record in self.read()]

    def read(self) -> list[dict[str, Any]]:
        """Read JSONL records starting at ``offset`` up to ``limit`` (if provided)."""
        if not self._client.exists(self._path):
            raise FileNotFoundError(f"HDFS path not found: {self._path}")

        raw = self._client.read_bytes(self._path).decode("utf-8")
        records: list[dict[str, Any]] = []
        end = None if self._limit is None else self._offset + self._limit

        idx = 0
        for line in raw.splitlines():
            stripped = line.strip()
            if not stripped:
                continue
            if idx < self._offset:
                idx += 1
                continue
            if end is not None and idx >= end:
                break
            payload = json.loads(stripped)
            if not isinstance(payload, dict):
                raise ValueError(f"Expected JSON object line, got {type(payload).__name__}")
            records.append(payload)
            idx += 1

        return records


class HDFSSink(ISink):
    """Writes JSON Lines records atomically to an HDFS path."""

    def __init__(self, client: HDFSClientProtocol, path: str) -> None:
        self._client = client
        self._path = path

    def write(self, data: Iterable[AvroPayload | dict[str, Any]]) -> None:
        """Serialize ``data`` to JSONL, write to a temp path, and atomically rename."""
        records = [record.data if isinstance(record, AvroPayload) else record for record in data]
        temp_path = f"{self._path}.tmp"
        lines = [json.dumps(record, sort_keys=True) for record in records]
        payload = ("\n".join(lines) + ("\n" if lines else "")).encode("utf-8")
        self._client.write_bytes(temp_path, payload)
        self._client.rename(temp_path, self._path)
