"""Common intermediate record representation for mini-marmaray pipelines."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any


@dataclass
class AvroPayload:
    """Standardized wrapper for records moving through the Marmaray pipeline.

    Mirrors Uber Marmaray's ``com.uber.marmaray.common.AvroPayload``.

    In Java, Marmaray wraps an Apache Avro ``GenericRecord`` along with optional
    fields so it can be serialized safely across Apache Spark executors.
    In Python, an Avro record maps naturally to a dictionary paired with an
    optional Avro schema dictionary (compatible with ``fastavro``).

    Attributes:
        data: The record payload as a mapping of field names to values.
        schema: Optional Avro schema represented as a JSON-compatible dictionary.
        metadata: Optional pipeline metadata attached to the record
            (e.g., source offset, partition, ingestion timestamp).
    """

    data: dict[str, Any]
    schema: dict[str, Any] | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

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
