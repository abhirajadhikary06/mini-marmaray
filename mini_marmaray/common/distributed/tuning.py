"""Spark AQE configuration, key-salting skew helpers, and shuffle/memory tuning."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Protocol

from mini_marmaray.common.distributed.contract import IDistributedTransform

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame


class SparkConfSetterProtocol(Protocol):
    """Minimal subset of ``pyspark.sql.RuntimeConfig``."""

    def set(self, key: str, value: str | int | bool) -> None: ...


class SparkTunableSessionProtocol(Protocol):
    """Minimal subset of ``pyspark.sql.SparkSession`` for applying tuning configs."""

    @property
    def conf(self) -> SparkConfSetterProtocol: ...


@dataclass(frozen=True)
class SparkTuningConfig:
    """Configuration for Spark Adaptive Query Execution, shuffles, and memory."""

    aqe_enabled: bool = True
    coalesce_partitions: bool = True
    skew_join_enabled: bool = True
    skew_join_factor: int = 5
    advisory_partition_size_bytes: int = 128 * 1024 * 1024
    shuffle_partitions: int = 200
    executor_memory: str = "8g"
    executor_memory_overhead: str = "2g"
    driver_memory: str = "4g"
    extra_conf: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.shuffle_partitions <= 0:
            raise ValueError("shuffle_partitions must be positive")
        if self.skew_join_factor <= 0:
            raise ValueError("skew_join_factor must be positive")
        if self.advisory_partition_size_bytes <= 0:
            raise ValueError("advisory_partition_size_bytes must be positive")

    def to_spark_conf(self) -> dict[str, str]:
        """Serialize tuning parameters into Spark configuration key-value pairs."""
        conf: dict[str, str] = {
            "spark.sql.adaptive.enabled": str(self.aqe_enabled).lower(),
            "spark.sql.adaptive.coalescePartitions.enabled": str(self.coalesce_partitions).lower(),
            "spark.sql.adaptive.skewJoin.enabled": str(self.skew_join_enabled).lower(),
            "spark.sql.adaptive.skewJoin.skewedPartitionFactor": str(self.skew_join_factor),
            "spark.sql.adaptive.advisoryPartitionSizeInBytes": str(
                self.advisory_partition_size_bytes
            ),
            "spark.sql.shuffle.partitions": str(self.shuffle_partitions),
            "spark.executor.memory": self.executor_memory,
            "spark.executor.memoryOverhead": self.executor_memory_overhead,
            "spark.driver.memory": self.driver_memory,
        }
        conf.update(self.extra_conf)
        return conf


def apply_spark_tuning(spark: SparkTunableSessionProtocol, config: SparkTuningConfig) -> None:
    """Apply ``config`` to a Spark session's runtime configuration."""
    for key, value in config.to_spark_conf().items():
        spark.conf.set(key, value)


class KeySaltingTransform(IDistributedTransform):
    """Adds a deterministic salt column to mitigate hot-key skew during shuffles.

    Uses a Spark SQL expression builder (injected or default ``abs(hash(...)) % N``
    style) so the transform stays lazy and compatible with lightweight tests.
    """

    def __init__(
        self,
        key_columns: Sequence[str],
        salt_buckets: int = 16,
        salt_column: str = "_salt",
        expr_builder: Callable[[Sequence[str], int], Column] | None = None,
    ) -> None:
        if not key_columns:
            raise ValueError("key_columns must be non-empty")
        if salt_buckets <= 1:
            raise ValueError("salt_buckets must be greater than 1")
        if not salt_column.strip():
            raise ValueError("salt_column must be non-empty")
        self._key_columns = list(key_columns)
        self._salt_buckets = salt_buckets
        self._salt_column = salt_column
        self._expr_builder = expr_builder

    @property
    def salt_column(self) -> str:
        """Name of the generated salt column."""
        return self._salt_column

    def _default_expr(self) -> str:
        joined = ", ".join(self._key_columns)
        return f"pmod(abs(hash({joined})), {self._salt_buckets})"

    def transform(self, dataframe: DataFrame) -> DataFrame:
        if self._expr_builder is not None:
            expr = self._expr_builder(self._key_columns, self._salt_buckets)
        else:
            from pyspark.sql.functions import expr as spark_expr

            expr = spark_expr(self._default_expr())
        return dataframe.withColumn(self._salt_column, expr)  # type: ignore[no-any-return]


class SaltUnsaltingTransform(IDistributedTransform):
    """Drops the temporary salt column after a skewed join or aggregation."""

    def __init__(self, salt_column: str = "_salt") -> None:
        if not salt_column.strip():
            raise ValueError("salt_column must be non-empty")
        self._salt_column = salt_column

    def transform(self, dataframe: DataFrame) -> DataFrame:
        return dataframe.drop(self._salt_column)  # type: ignore[no-any-return]
