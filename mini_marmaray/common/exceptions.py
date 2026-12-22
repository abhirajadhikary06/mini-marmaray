"""Shared exception hierarchy for mini-marmaray."""


class MarmarayError(Exception):
    """Base exception for all mini-marmaray errors."""


class ConfigurationError(MarmarayError):
    """Raised when configuration loading, parsing, or validation fails."""


class MissingConfigurationError(ConfigurationError):
    """Raised when a required configuration property is missing."""


class DataConversionError(MarmarayError):
    """Raised when converting records between formats fails."""


class SourceError(MarmarayError):
    """Raised when reading from a data source fails."""


class SinkError(MarmarayError):
    """Raised when writing or committing to a data sink fails."""


class MetadataError(MarmarayError):
    """Raised when reading or updating execution metadata fails."""
