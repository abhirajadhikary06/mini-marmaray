"""Configuration container for mini-marmaray pipelines."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from mini_marmaray.common.exceptions import (
    ConfigurationError,
    MissingConfigurationError,
)

_SENSITIVE_KEY_PARTS = (
    "password",
    "passwd",
    "secret",
    "token",
    "api_key",
    "apikey",
    "credential",
    "auth",
)
REDACTED_VALUE = "***REDACTED***"


def is_sensitive_key(key: str) -> bool:
    """Return True if a configuration key likely holds credentials or secrets."""
    lowered = key.lower()
    return any(part in lowered for part in _SENSITIVE_KEY_PARTS)


def redact_mapping(values: dict[str, Any]) -> dict[str, Any]:
    """Return a shallow copy of ``values`` with sensitive entries masked."""
    return {
        key: (REDACTED_VALUE if is_sensitive_key(key) else value)
        for key, value in values.items()
    }


@dataclass
class Configuration:
    """Key-value configuration wrapper mirroring Marmaray's ``Configuration``.

    Supports loading from dictionaries, JSON files, or ``.properties``-style
    ``key=value`` files (without requiring external dependencies).
    """

    properties: dict[str, Any] = field(default_factory=dict)

    def get_property(self, key: str, default: Any = None) -> Any:
        """Return the value for ``key``, or ``default`` if not present."""
        return self.properties.get(key, default)

    def get_required_property(self, key: str) -> Any:
        """Return the value for ``key`` or raise ``MissingConfigurationError``."""
        if key not in self.properties:
            raise MissingConfigurationError(f"Missing required configuration property: '{key}'")
        return self.properties[key]

    def set_property(self, key: str, value: Any) -> None:
        """Set or overwrite a configuration property."""
        self.properties[key] = value

    def redacted_properties(self) -> dict[str, Any]:
        """Return a safe copy of ``properties`` with sensitive values masked."""
        return redact_mapping(self.properties)

    def get_int(self, key: str, default: int | None = None) -> int:
        """Return a property value coerced to ``int``."""
        if key not in self.properties:
            if default is not None:
                return default
            raise MissingConfigurationError(f"Missing required integer property: '{key}'")
        try:
            return int(self.properties[key])
        except (TypeError, ValueError) as exc:
            raise ConfigurationError(f"Property '{key}' must be an integer") from exc

    def get_bool(self, key: str, default: bool | None = None) -> bool:
        """Return a property value coerced to ``bool``."""
        if key not in self.properties:
            if default is not None:
                return default
            raise MissingConfigurationError(f"Missing required boolean property: '{key}'")
        value = self.properties[key]
        if isinstance(value, bool):
            return value
        if isinstance(value, str):
            lowered = value.strip().lower()
            if lowered in {"true", "1", "yes"}:
                return True
            if lowered in {"false", "0", "no"}:
                return False
        raise ConfigurationError(f"Property '{key}' must be a boolean")

    def get_subset(self, prefix: str) -> Configuration:
        """Return a new ``Configuration`` containing keys starting with ``prefix``."""
        filtered = {k[len(prefix) :]: v for k, v in self.properties.items() if k.startswith(prefix)}
        return Configuration(properties=filtered)

    @classmethod
    def from_json_file(cls, path: str | Path) -> Configuration:
        """Load configuration from a JSON file."""
        file_path = Path(path)
        if not file_path.exists():
            raise ConfigurationError(f"Configuration file not found: {file_path}")
        try:
            data = json.loads(file_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise ConfigurationError(f"Invalid JSON in configuration file: {file_path}") from exc
        if not isinstance(data, dict):
            raise ConfigurationError("JSON configuration root must be an object/dict")
        return cls(properties=data)

    @classmethod
    def from_properties_file(cls, path: str | Path) -> Configuration:
        """Load configuration from a Java-style ``key=value`` properties file."""
        file_path = Path(path)
        if not file_path.exists():
            raise ConfigurationError(f"Configuration file not found: {file_path}")
        props: dict[str, Any] = {}
        for raw_line in file_path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            if "=" not in line:
                raise ConfigurationError(f"Invalid property line (missing '='): {line}")
            key, value = line.split("=", 1)
            props[key.strip()] = value.strip()
        return cls(properties=props)