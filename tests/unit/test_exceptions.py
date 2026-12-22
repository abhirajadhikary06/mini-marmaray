"""Unit tests for common exceptions."""

from mini_marmaray.common.exceptions import (
    ConfigurationError,
    MarmarayError,
    MissingConfigurationError,
)


def test_exception_hierarchy() -> None:
    assert issubclass(ConfigurationError, MarmarayError)
    assert issubclass(MissingConfigurationError, ConfigurationError)
