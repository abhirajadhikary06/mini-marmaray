"""Unit tests for logging utilities."""

import logging

from mini_marmaray.utilities.logging_utils import configure_logging, get_logger


def test_logging_helper() -> None:
    configure_logging(level=logging.DEBUG)
    logger = get_logger("mini_marmaray.test")
    assert logger.name == "mini_marmaray.test"
