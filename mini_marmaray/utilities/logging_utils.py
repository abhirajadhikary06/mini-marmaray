"""Centralized logging setup for mini-marmaray."""

from __future__ import annotations

import logging

DEFAULT_LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"


def configure_logging(level: int = logging.INFO, log_format: str = DEFAULT_LOG_FORMAT) -> None:
    """Configure root logging for mini-marmaray."""
    logging.basicConfig(level=level, format=log_format, force=True)


def get_logger(name: str) -> logging.Logger:
    """Return a module-scoped logger."""
    return logging.getLogger(name)
