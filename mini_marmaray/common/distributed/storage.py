"""Distributed columnar (Parquet/Avro) file and HDFS connectors."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal, Protocol

from mini_marmaray.common.distributed.contract import IDistributedSink, IDistributedSource

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

StorageFormat = Literal["parquet", "avro"]
CompressionCodec = Literal["zstd", "snappy", "gzip", "uncompressed"]
WriteMode = Literal["overwrite", "append", "errorifexists", "ignore"]


class SparkReaderProtocol(Protocol):
    """Minimal subset of ``pyspark.sql.DataFrameReader``."""

    def format(self, source: str) -> SparkReaderProtocol: ...

    def option(self, key: str, value: str) -> SparkReaderProtocol: ...

    def load(self, path: str) -> Any: ...


class SparkSessionProtocol(Protocol):
    """Minimal subset of ``pyspark.sql.SparkSession`` needed by storage connectors."""

    @property
    def read(self) -> SparkReaderProtocol: ...


@dataclass(frozen=True)
class ColumnarStorageConfig:
    """Configuration for Parquet/Avro distributed reads and writes."""

    path: str
    file_format: StorageFormat = "parquet"
    compression: CompressionCodec = "zstd"
    mode: WriteMode = "overwrite"
    partition_by: tuple[str, ...] = ()
    extra_options: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.path.strip():
            raise ValueError("path must be non-empty")

    def to_writer_options(self) -> dict[str, str]:
        """Return Spark DataFrameWriter options including format-specific compression."""
        options: dict[str, str] = {"compression": self.compression}
        options.update(self.extra_options)
        return options


class DistributedFileColumnarSource(IDistributedSource):
    """Reads Parquet or Avro datasets lazily from local/object storage paths."""

    def __init__(
        self,
        spark: SparkSessionProtocol,
        config: ColumnarStorageConfig,
    ) -> None:
        self._spark = spark
        self._config = config

    def read(self) -> DataFrame:
        reader = self._spark.read.format(self._config.file_format)
        for key, value in self._config.extra_options.items():
            reader = reader.option(key, value)
        return reader.load(self._config.path)  # type: ignore[no-any-return]


class DistributedFileColumnarSink(IDistributedSink):
    """Writes lazy DataFrames as Parquet or Avro with ZSTD/Snappy compression."""

    def __init__(self, config: ColumnarStorageConfig) -> None:
        self._config = config

    def write(self, dataframe: DataFrame) -> None:
        writer = dataframe.write.format(self._config.file_format).mode(self._config.mode)
        for key, value in self._config.to_writer_options().items():
            writer = writer.option(key, value)
        if self._config.partition_by:
            writer = writer.partitionBy(*self._config.partition_by)
        writer.save(self._config.path)


class DistributedHDFSColumnarSource(DistributedFileColumnarSource):
    """Reads Parquet or Avro datasets lazily from an HDFS path."""

    def __init__(
        self,
        spark: SparkSessionProtocol,
        config: ColumnarStorageConfig,
    ) -> None:
        if not config.path.startswith(("hdfs://", "/")):
            raise ValueError(f"Expected HDFS URI or absolute path, got: {config.path}")
        super().__init__(spark=spark, config=config)


class DistributedHDFSColumnarSink(DistributedFileColumnarSink):
    """Writes lazy DataFrames as Parquet or Avro to an HDFS path."""

    def __init__(self, config: ColumnarStorageConfig) -> None:
        if not config.path.startswith(("hdfs://", "/")):
            raise ValueError(f"Expected HDFS URI or absolute path, got: {config.path}")
        super().__init__(config=config)


def make_columnar_config(
    path: str,
    file_format: StorageFormat = "parquet",
    compression: CompressionCodec = "zstd",
    mode: WriteMode = "overwrite",
    partition_by: Sequence[str] = (),
) -> ColumnarStorageConfig:
    """Convenience helper to construct a ``ColumnarStorageConfig``."""
    return ColumnarStorageConfig(
        path=path,
        file_format=file_format,
        compression=compression,
        mode=mode,
        partition_by=tuple(partition_by),
    )
