"""Common intermediate record representation backed by fastavro."""

from __future__ import annotations

import io
import json
from dataclasses import dataclass, field
from typing import Any

import fastavro
from fastavro.schema import parse_schema
from fastavro.validation import validate


class AvroSchemaValidationError(ValueError):
    """Raised when ``data`` does not conform to the attached Avro schema."""


def _compile_schema(schema: dict[str, Any]) -> Any:
    """Parse and cache an Avro schema dict for fastavro validation/I/O."""
    canonical = json.dumps(schema, sort_keys=True)
    return parse_schema(json.loads(canonical), expand=True)


@dataclass
class AvroPayload:
    """Standardized wrapper for records moving through the Marmaray pipeline.

    Mirrors Uber Marmaray's ``com.uber.marmaray.common.AvroPayload``.

    Attributes:
        data: The record payload as a mapping of field names to values.
        schema: Optional Avro schema represented as a JSON-compatible dictionary.
        metadata: Optional pipeline metadata attached to the record
            (e.g., source offset, partition, ingestion timestamp).
    """

    data: dict[str, Any]
    schema: dict[str, Any] | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    _parsed_schema: Any = field(default=None, init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        if not isinstance(self.data, dict):
            raise TypeError(f"AvroPayload.data must be a dict, got {type(self.data).__name__}")
        if self.schema is not None and not isinstance(self.schema, dict):
            raise TypeError(
                f"AvroPayload.schema must be a dict or None, got {type(self.schema).__name__}"
            )
        if not isinstance(self.metadata, dict):
            raise TypeError(
                f"AvroPayload.metadata must be a dict, got {type(self.metadata).__name__}"
            )
        if self.schema is not None:
            self._parsed_schema = _compile_schema(self.schema)

    def get_field(self, field_name: str, default: Any = None) -> Any:
        """Return a field value from ``data``, or ``default`` if missing."""
        return self.data.get(field_name, default)

    def get_metadata(self, key: str, default: Any = None) -> Any:
        """Return a metadata value from ``metadata``, or ``default`` if missing."""
        return self.metadata.get(key, default)

    @property
    def schema_json(self) -> str | None:
        """Return the Avro schema serialized as a JSON string, if present."""
        if self.schema is None:
            return None
        return json.dumps(self.schema, sort_keys=True)

    def to_dict(self) -> dict[str, Any]:
        """Return a shallow dictionary copy of the record data."""
        return dict(self.data)

    def validate_schema(self) -> None:
        """Validate ``data`` against the attached Avro schema using ``fastavro``."""
        if self._parsed_schema is None:
            return
        try:
            validate(self.data, self._parsed_schema, raise_errors=True)
        except Exception as exc:  # noqa: BLE001
            raise AvroSchemaValidationError(str(exc)) from exc

    def to_avro_bytes(self) -> bytes:
        """Serialize ``data`` into schemaless Avro bytes via ``fastavro``."""
        if self._parsed_schema is None:
            raise ValueError("Cannot encode Avro bytes without a schema")
        self.validate_schema()

        buf = io.BytesIO()
        fastavro.schemaless_writer(buf, self._parsed_schema, self.data)
        return buf.getvalue()

    @classmethod
    def from_avro_bytes(
        cls,
        payload: bytes,
        schema: dict[str, Any],
        metadata: dict[str, Any] | None = None,
    ) -> AvroPayload:
        """Deserialize schemaless Avro bytes into an ``AvroPayload`` via ``fastavro``."""
        parsed = _compile_schema(schema)
        buf = io.BytesIO(payload)
        record = fastavro.schemaless_reader(buf, parsed)
        if not isinstance(record, dict):
            raise ValueError("Expected Avro schema to decode to a record object")
        return cls(data=dict(record), schema=schema, metadata=dict(metadata or {}))
