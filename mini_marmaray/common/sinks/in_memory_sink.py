"""In-memory sink implementation for local runs and unit testing."""

from __future__ import annotations

from collections.abc import Iterable

from mini_marmaray.common.data.avro_payload import AvroPayload
from mini_marmaray.common.sinks.sink import ISink


class InMemorySink(ISink):
    """Collects written ``AvroPayload`` records in memory."""

    def __init__(self) -> None:
        self.records: list[AvroPayload] = []

    def write(self, data: Iterable[AvroPayload]) -> None:
        """Append incoming ``AvroPayload`` records to the in-memory buffer."""
        self.records.extend(data)
