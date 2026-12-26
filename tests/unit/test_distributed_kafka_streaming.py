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
class FakeStreamingQuery:
    id: str = "query-1"
    isActive: bool = True
    stopped: bool = False
    waited_timeouts: list[int | None] = field(default_factory=list)
    _exception: Exception | None = None

    def stop(self) -> None:
        self.stopped = True
        self.isActive = False

    def awaitTermination(self, timeout: int | None = None) -> Any:
        self.waited_timeouts.append(timeout)
        if self._exception is not None:
            raise self._exception
        return None

    def exception(self) -> Exception | None:
        return self._exception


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
    query: FakeStreamingQuery = field(default_factory=FakeStreamingQuery)

    def format(self, source: str) -> FakeStreamWriter:
        self.fmt = source
        return self

    def outputMode(self, output_mode: str) -> FakeStreamWriter:
        self.mode = output_mode
        return self

    def option(self, key: str, value: str) -> FakeStreamWriter:
        self.options[key] = value
        return self

    def start(self) -> FakeStreamingQuery:
        self.started = True
        return self.query


@dataclass
class FakeStreamingDataFrame:
    writer: FakeStreamWriter = field(default_factory=FakeStreamWriter)

    @property
    def writeStream(self) -> FakeStreamWriter:
        return self.writer


def test_kafka_streaming_source_and_sink_query_lifecycle() -> None:
    spark = FakeStreamingSpark()
    query = FakeStreamingQuery(id="q-active")
    df = FakeStreamingDataFrame(writer=FakeStreamWriter(query=query))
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

    sink = DistributedKafkaStreamingSink(config)
    returned_query = sink.start_query(df)  # type: ignore[arg-type]
    assert returned_query is query
    assert sink.query is query
    assert df.writer.started is True
    assert df.writer.options["checkpointLocation"] == "/checkpoints/kafka_events"
    assert sink.status() == {
        "id": "q-active",
        "state": "active",
        "is_active": True,
        "exception": None,
    }

    sink.wait(timeout=5)
    assert query.waited_timeouts == [5]

    sink.stop()
    assert query.stopped is True
    assert sink.status()["state"] == "stopped"
    assert sink.status()["is_active"] is False


def test_kafka_streaming_failed_query_status_and_wait() -> None:
    boom = RuntimeError("broker disconnected")
    query = FakeStreamingQuery(id="q-failed", isActive=False, _exception=boom)
    df = FakeStreamingDataFrame(writer=FakeStreamWriter(query=query))
    config = KafkaStreamingConfig(
        bootstrap_servers="localhost:9092",
        topic="events",
        checkpoint_location="/checkpoints/kafka_failed",
    )

    sink = DistributedKafkaStreamingSink(config)
    sink.write(df)  # type: ignore[arg-type]

    status = sink.status()
    assert status["state"] == "failed"
    assert status["is_active"] is False
    assert status["exception"] is boom

    with pytest.raises(RuntimeError, match="broker disconnected"):
        sink.wait()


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
    with pytest.raises(ValueError, match="checkpoint_location is required"):
        config = KafkaStreamingConfig(
            bootstrap_servers="localhost:9092",
            topic="events",
            checkpoint_location="   ",
        )
        DistributedKafkaStreamingSink(config)
