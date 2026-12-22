"""In-memory source implementation for local runs and unit testing."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from mini_marmaray.common.converters.data_converter import (
    DataConverter,
    DictToAvroPayloadConverter,
)
from mini_marmaray.common.data.avro_payload import AvroPayload
from mini_marmaray.common.sources.source import ISource


class InMemorySource(ISource):
    """Reads plain ``dict`` records from memory and converts them to ``AvroPayload``."""

    def __init__(
        self,
        records: list[dict[str, Any]],
        converter: DataConverter[dict[str, Any], AvroPayload] | None = None,
    ) -> None:
        self._records = records
        self._converter = converter or DictToAvroPayloadConverter()

    def get_data(self) -> Iterable[AvroPayload]:
        """Yield each input record converted into an ``AvroPayload``."""
        for record in self._records:
            yield self._converter.convert(record)
