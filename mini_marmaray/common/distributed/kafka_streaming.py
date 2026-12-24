"""Partitioned Kafka streaming connector backed by Spark Structured Streaming."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal, Protocol

from mini_marmaray.common.distributed.contract import IDistributedSink, IDistributedSource

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

StartingOffsets = Literal["earliest", "latest"]
OutputMode = Literal["append", "update", "complete"]


class SparkStreamReaderProtocol(Protocol):
    """Minimal subset of ``pyspark.sql.streaming.DataStreamReader``."""

    def format(self, source: str) -> SparkStreamReaderProtocol: ...

    def option(self, key: str, value: str) -> SparkStreamReaderProtocol: ...

    def load(self) -> Any: ...


class SparkStreamingSessionProtocol(Protocol):
    """Minimal subset of ``pyspark.sql.SparkSession`` for Structured Streaming."""

    @property
    def readStream(self) -> SparkStreamReaderProtocol: ...


@dataclass(frozen=True)
class KafkaStreamingConfig:
    """Configuration for Spark Structured Streaming Kafka reads and writes."""

    bootstrap_servers: str
    topic: str
    starting_offsets: StartingOffsets = "latest"
    checkpoint_location: str | None = None
    output_mode: OutputMode = "append"
    max_offsets_per_trigger: int | None = None
    fail_on_data_loss: bool = False
    extra_options: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.bootstrap_servers.strip():
            raise ValueError("bootstrap_servers must be non-empty")
        if not self.topic.strip():
            raise ValueError("topic must be non-empty")
        if self.max_offsets_per_trigger is not None and self.max_offsets_per_trigger <= 0:
            raise ValueError("max_offsets_per_trigger must be positive")

    def to_reader_options(self) -> dict[str, str]:
        """Return Spark Structured Streaming Kafka reader options."""
        options: dict[str, str] = {
            "kafka.bootstrap.servers": self.bootstrap_servers,
            "subscribe": self.topic,
            "startingOffsets": self.starting_offsets,
            "failOnDataLoss": str(self.fail_on_data_loss).lower(),
        }
        if self.max_offsets_per_trigger is not None:
            options["maxOffsetsPerTrigger"] = str(self.max_offsets_per_trigger)
        options.update(self.extra_options)
        return options

    def to_writer_options(self) -> dict[str, str]:
        """Return Spark Structured Streaming Kafka writer options."""
        options: dict[str, str] = {
            "kafka.bootstrap.servers": self.bootstrap_servers,
            "topic": self.topic,
        }
        if self.checkpoint_location:
            options["checkpointLocation"] = self.checkpoint_location
        options.update(self.extra_options)
        return options


class DistributedKafkaStreamingSource(IDistributedSource):
    """Reads Kafka topic partitions in parallel via Spark Structured Streaming."""

    def __init__(
        self,
        spark: SparkStreamingSessionProtocol,
        config: KafkaStreamingConfig,
    ) -> None:
        self._spark = spark
        self._config = config

    def read(self) -> DataFrame:
        reader = self._spark.readStream.format("kafka")
        for key, value in self._config.to_reader_options().items():
            reader = reader.option(key, value)
        return reader.load()  # type: ignore[no-any-return]


class DistributedKafkaStreamingSink(IDistributedSink):
    """Writes streaming DataFrames to Kafka partitions with checkpointed offsets."""

    def __init__(self, config: KafkaStreamingConfig) -> None:
        if not config.checkpoint_location:
            raise ValueError("checkpoint_location is required for Kafka streaming writes")
        self._config = config

    def write(self, dataframe: DataFrame) -> None:
        writer = dataframe.writeStream.format("kafka").outputMode(self._config.output_mode)
        for key, value in self._config.to_writer_options().items():
            writer = writer.option(key, value)
        writer.start()
