"""Partitioned Kafka streaming connector backed by Spark Structured Streaming."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal, Protocol

from mini_marmaray.common.distributed.contract import IDistributedSink, IDistributedSource

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

StartingOffsets = Literal["earliest", "latest"]
OutputMode = Literal["append", "update", "complete"]


class StreamingQueryProtocol(Protocol):
    """Minimal subset of ``pyspark.sql.streaming.StreamingQuery``."""

    @property
    def id(self) -> str: ...

    @property
    def isActive(self) -> bool: ...

    def stop(self) -> None: ...

    def awaitTermination(self, timeout: int | None = None) -> Any: ...

    def exception(self) -> Any: ...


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

    def require_checkpoint_location(self) -> str:
        """Return a validated non-empty checkpoint location or raise ``ValueError``."""
        if not self.checkpoint_location or not self.checkpoint_location.strip():
            raise ValueError("checkpoint_location is required for Kafka streaming writes")
        return self.checkpoint_location.strip()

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
        checkpoint = self.require_checkpoint_location()
        options: dict[str, str] = {
            "kafka.bootstrap.servers": self.bootstrap_servers,
            "topic": self.topic,
            "checkpointLocation": checkpoint,
        }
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
        config.require_checkpoint_location()
        self._config = config
        self._query: StreamingQueryProtocol | None = None

    @property
    def query(self) -> StreamingQueryProtocol | None:
        """Return the most recently started Spark ``StreamingQuery`` handle, if any."""
        return self._query

    def _require_query(self) -> StreamingQueryProtocol:
        if self._query is None:
            raise RuntimeError("No Kafka streaming query has been started")
        return self._query

    def start_query(self, dataframe: DataFrame) -> StreamingQueryProtocol:
        """Start the Spark Structured Streaming query and return its handle."""
        writer = dataframe.writeStream.format("kafka").outputMode(self._config.output_mode)
        for key, value in self._config.to_writer_options().items():
            writer = writer.option(key, value)
        query = writer.start()
        self._query = query
        return query

    def write(self, dataframe: DataFrame) -> None:
        """Start the streaming sink query and retain the query handle."""
        self.start_query(dataframe)

    def status(self) -> dict[str, Any]:
        """Return current lifecycle status for the active or last streaming query."""
        query = self._require_query()
        err = query.exception()
        if err is not None:
            state = "failed"
        elif query.isActive:
            state = "active"
        else:
            state = "stopped"
        return {
            "id": query.id,
            "state": state,
            "is_active": query.isActive,
            "exception": err,
        }

    def stop(self) -> None:
        """Stop the streaming query if one has been started."""
        query = self._require_query()
        query.stop()

    def wait(self, timeout: int | None = None) -> Any:
        """Wait for the streaming query to terminate (optionally with a timeout)."""
        query = self._require_query()
        return query.awaitTermination(timeout=timeout)
