"""DataConverter interface mirroring Uber Marmaray's DataConverter."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any

from mini_marmaray.common.data.avro_payload import AvroPayload
from mini_marmaray.common.exceptions import DataConversionError


class DataConverter[TInput, TOutput](ABC):
    """Abstract base class for converting records between pipeline formats.

    Mirrors Uber Marmaray's ``DataConverter<DI, DO>``.
    """

    @abstractmethod
    def convert(self, record: TInput) -> TOutput:
        """Convert a single input ``record`` into the target output type.

        Raises:
            DataConversionError: If the record cannot be converted.
        """


class DictToAvroPayloadConverter(DataConverter[dict[str, Any], AvroPayload]):
    """Converts a plain Python ``dict`` record into an ``AvroPayload``."""

    def __init__(self, schema: dict[str, Any] | None = None) -> None:
        self._schema = schema

    def convert(self, record: dict[str, Any]) -> AvroPayload:
        """Wrap ``record`` in an ``AvroPayload`` with the optional schema."""
        if not isinstance(record, dict):
            raise DataConversionError(
                f"Expected dict record for conversion, got {type(record).__name__}"
            )
        return AvroPayload(data=dict(record), schema=self._schema)
