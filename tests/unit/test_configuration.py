"""Unit tests for Configuration."""

import json
from pathlib import Path

import pytest

from mini_marmaray.common.configuration import Configuration
from mini_marmaray.common.exceptions import (
    ConfigurationError,
    MissingConfigurationError,
)


def test_configuration_basic_and_typed_getters() -> None:
    cfg = Configuration({"app.name": "mini-marmaray", "batch.size": "100", "enabled": "true"})

    assert cfg.get_property("app.name") == "mini-marmaray"
    assert cfg.get_property("missing", "fallback") == "fallback"
    assert cfg.get_required_property("app.name") == "mini-marmaray"
    assert cfg.get_int("batch.size") == 100
    assert cfg.get_bool("enabled") is True

    with pytest.raises(MissingConfigurationError):
        cfg.get_required_property("does.not.exist")

    with pytest.raises(ConfigurationError):
        cfg.get_int("app.name")


def test_configuration_subset() -> None:
    cfg = Configuration({"source.host": "localhost", "source.port": "9092", "sink.type": "hdfs"})
    source_cfg = cfg.get_subset("source.")

    assert source_cfg.properties == {"host": "localhost", "port": "9092"}


def test_configuration_from_json_and_properties(tmp_path: Path) -> None:
    json_file = tmp_path / "config.json"
    json_file.write_text(json.dumps({"env": "dev", "retries": 3}), encoding="utf-8")
    assert Configuration.from_json_file(json_file).get_int("retries") == 3

    props_file = tmp_path / "config.properties"
    props_file.write_text("# comment\nenv=prod\nretries=5\n", encoding="utf-8")
    assert Configuration.from_properties_file(props_file).get_property("env") == "prod"
