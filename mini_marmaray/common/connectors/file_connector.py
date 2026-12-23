"""File-based source and sink connectors supporting JSONL and CSV formats."""

from __future__ import annotations

import csv
import json
from collections.abc import Iterable
from pathlib import Path
from typing import Any, Literal

from mini_marmaray.common.data.avro_payload import AvroPayload
from mini_marmaray.common.sinks.sink import ISink
from mini_marmaray.common.sources.source import ISource

FileFormat = Literal["jsonl", "csv"]


class FileSource(ISource):
    """Reads records from a local JSONL or CSV file."""

    def __init__(
        self,
        path: str | Path,
        file_format: FileFormat = "jsonl",
        offset: int = 0,
        limit: int | None = None,
    ) -> None:
        if offset < 0:
            raise ValueError("offset must be non-negative")
        if limit is not None and limit < 0:
            raise ValueError("limit must be non-negative")
        self._path = Path(path)
        self._format = file_format
        self._offset = offset
        self._limit = limit

    def get_data(self) -> list[AvroPayload]:
        """Read records as ``AvroPayload`` items."""
        return [AvroPayload(data=record) for record in self.read()]

    def read(self) -> list[dict[str, Any]]:
        """Read records starting at ``offset`` up to ``limit`` (if provided)."""
        if not self._path.exists():
            raise FileNotFoundError(f"Source file not found: {self._path}")

        records: list[dict[str, Any]] = []
        end = None if self._limit is None else self._offset + self._limit

        if self._format == "jsonl":
            with self._path.open("r", encoding="utf-8") as handle:
                for idx, line in enumerate(handle):
                    stripped = line.strip()
                    if not stripped:
                        continue
                    if idx < self._offset:
                        continue
                    if end is not None and idx >= end:
                        break
                    records.append(json.loads(stripped))
        elif self._format == "csv":
            with self._path.open("r", encoding="utf-8", newline="") as handle:
                reader = csv.DictReader(handle)
                for idx, row in enumerate(reader):
                    if idx < self._offset:
                        continue
                    if end is not None and idx >= end:
                        break
                    records.append(dict(row))
        else:
            raise ValueError(f"Unsupported file format: {self._format}")

        return records


class FileSink(ISink):
    """Writes records atomically to a local JSONL or CSV file."""

    def __init__(self, path: str | Path, file_format: FileFormat = "jsonl") -> None:
        self._path = Path(path)
        self._format = file_format

    def write(self, data: Iterable[AvroPayload | dict[str, Any]]) -> None:
        """Atomically write ``data`` to the configured target file."""
        records = [record.data if isinstance(record, AvroPayload) else record for record in data]
        self._path.parent.mkdir(parents=True, exist_ok=True)
        temp_path = self._path.with_suffix(f"{self._path.suffix}.tmp")

        if self._format == "jsonl":
            with temp_path.open("w", encoding="utf-8") as handle:
                for record in records:
                    handle.write(json.dumps(record, sort_keys=True) + "\n")
        elif self._format == "csv":
            fieldnames = list(records[0].keys()) if records else []
            with temp_path.open("w", encoding="utf-8", newline="") as handle:
                writer = csv.DictWriter(handle, fieldnames=fieldnames)
                if fieldnames:
                    writer.writeheader()
                    writer.writerows(records)
        else:
            raise ValueError(f"Unsupported file format: {self._format}")

        temp_path.replace(self._path)
