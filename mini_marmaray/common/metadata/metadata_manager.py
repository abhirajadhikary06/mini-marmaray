"""Metadata management for persisting pipeline run state and checkpoints."""

from __future__ import annotations

import json
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any


class MetadataManager(ABC):
    """Base contract for reading, updating, and saving job metadata."""

    @abstractmethod
    def load_metadata(self) -> dict[str, Any]:
        """Load persisted metadata from the previous run."""

    @abstractmethod
    def set(self, key: str, value: Any) -> None:
        """Set a metadata key in the current run state."""

    @abstractmethod
    def get(self, key: str, default: Any = None) -> Any:
        """Retrieve a metadata key from the current run state."""

    @abstractmethod
    def save_metadata(self) -> None:
        """Persist the current metadata state."""


class FileMetadataManager(MetadataManager):
    """JSON file-backed metadata manager with atomic writes."""

    def __init__(self, metadata_path: str | Path) -> None:
        self._path = Path(metadata_path)
        self._state: dict[str, Any] = {}

    def load_metadata(self) -> dict[str, Any]:
        """Load JSON metadata from disk, returning an empty dict if missing."""
        if not self._path.exists():
            self._state = {}
            return dict(self._state)

        with self._path.open("r", encoding="utf-8") as handle:
            data = json.load(handle)

        if not isinstance(data, dict):
            raise ValueError(f"Expected JSON object in {self._path}, got {type(data).__name__}")

        self._state = data
        return dict(self._state)

    def set(self, key: str, value: Any) -> None:
        """Store a metadata key-value pair in memory."""
        self._state[key] = value

    def get(self, key: str, default: Any = None) -> Any:
        """Read a metadata value, returning ``default`` if missing."""
        return self._state.get(key, default)

    def save_metadata(self) -> None:
        """Atomically persist current metadata via a temporary file rename."""
        self._path.parent.mkdir(parents=True, exist_ok=True)
        temp_path = self._path.with_suffix(f"{self._path.suffix}.tmp")

        with temp_path.open("w", encoding="utf-8") as handle:
            json.dump(self._state, handle, indent=2, sort_keys=True)

        temp_path.replace(self._path)
