"""Unit tests for partitioned Kafka Structured Streaming connectors."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import pytest

from mini_marmaray.common.distributed import (
    DistributedKafkaStreamingSink,
    DistributedKafkaStreamingSource,
    KafkaStreamingConfig,
)


@dataclass
class FakeStreamReader:
    fmt: str | None = None
    options: dict[str, str] = field(default_factory=dict)

    def format(self, source: str) -> FakeStreamReader:
        self.fmt = source
        return self

    def option(self, key: str, value: str) -> FakeStreamReader:
        self.options[key] = value
        return self

    def load(self) -> dict[str, Any]:
        return {"format": self.fmt, "options": dict(self.options)}


@dataclass
class FakeStreamingSpark:
    reader: FakeStreamReader = field(default_factory=FakeStreamReader)

    @property
    def readStream(self) -> FakeStreamReader:
        return self.reader


@dataclass
class FakeStreamWriter:
    fmt: str | None = None
    mode: str | None = None
    options: dict[str, str] = field(default_factory=dict)
    started: bool = False

    def format(self, source: str) -> FakeStreamWriter:
        self.fmt = source
        return self

    def outputMode(self, output_mode: str) -> FakeStreamWriter:
        self.mode = output_mode
        return self

    def option(self, key: str, value: str) -> FakeStreamWriter:
        self.options[key] = value
        return self

    def start(self) -> None:
        self.started = True


@dataclass
class FakeStreamingDataFrame:
    writer: FakeStreamWriter = field(default_factory=FakeStreamWriter)

    @property
    def writeStream(self) -> FakeStreamWriter:
        return self.writer


def test_kafka_streaming_source_and_sink() -> None:
    spark = FakeStreamingSpark()
    df = FakeStreamingDataFrame()
    config = KafkaStreamingConfig(
        bootstrap_servers="broker1:9092,broker2:9092",
        topic="events",
        starting_offsets="earliest",
        checkpoint_location="/checkpoints/kafka_events",
        max_offsets_per_trigger=50000,
    )

    stream_df: Any = DistributedKafkaStreamingSource(spark, config).read()
    assert stream_df["format"] == "kafka"
    assert stream_df["options"]["subscribe"] == "events"
    assert stream_df["options"]["startingOffsets"] == "earliest"
    assert stream_df["options"]["maxOffsetsPerTrigger"] == "50000"
    assert stream_df["options"]["failOnDataLoss"] == "false"

    DistributedKafkaStreamingSink(config).write(df)  # type: ignore[arg-type]
    assert df.writer.started is True
    assert df.writer.fmt == "kafka"
    assert df.writer.mode == "append"
    assert df.writer.options["topic"] == "events"
    assert df.writer.options["checkpointLocation"] == "/checkpoints/kafka_events"


def test_kafka_streaming_validation_errors() -> None:
    with pytest.raises(ValueError, match="bootstrap_servers must be non-empty"):
        KafkaStreamingConfig(bootstrap_servers=" ", topic="events")
    with pytest.raises(ValueError, match="max_offsets_per_trigger must be positive"):
        KafkaStreamingConfig(
            bootstrap_servers="localhost:9092",
            topic="events",
            max_offsets_per_trigger=0,
        )
    with pytest.raises(ValueError, match="checkpoint_location is required"):
        config = KafkaStreamingConfig(bootstrap_servers="localhost:9092", topic="events")
        DistributedKafkaStreamingSink(config)
