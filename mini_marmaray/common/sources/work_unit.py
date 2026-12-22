"""WorkUnit representation mirroring Uber Marmaray's IWorkUnit."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class WorkUnit:
    """Represents a single partition/slice of source data to process.

    Examples:
        - A Kafka topic partition with ``start_offset`` and ``end_offset``.
        - A single file path or byte range in a directory.
        - A database primary-key range.
    """

    id: str
    properties: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.id or not isinstance(self.id, str):
            raise ValueError("WorkUnit.id must be a non-empty string")
        if not isinstance(self.properties, dict):
            raise TypeError(
                f"WorkUnit.properties must be a dict, got {type(self.properties).__name__}"
            )

    def get_property(self, key: str, default: Any = None) -> Any:
        """Return a property value for this work unit, or ``default`` if absent."""
        return self.properties.get(key, default)
