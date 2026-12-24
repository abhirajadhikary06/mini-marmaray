"""Unit tests for Spark AQE, key salting, and shuffle/memory tuning."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import pytest

from mini_marmaray.common.distributed import (
    KeySaltingTransform,
    SaltUnsaltingTransform,
    SparkTuningConfig,
    apply_spark_tuning,
)


@dataclass
class FakeConf:
    entries: dict[str, str] = field(default_factory=dict)

    def set(self, key: str, value: str | int | bool) -> None:
        self.entries[key] = str(value)


@dataclass
class FakeSpark:
    conf: FakeConf = field(default_factory=FakeConf)


@dataclass
class FakeDataFrame:
    columns: list[str]
    added: dict[str, Any] = field(default_factory=dict)
    dropped: list[str] = field(default_factory=list)

    def withColumn(self, col_name: str, expr: Any) -> FakeDataFrame:
        cols = self.columns if col_name in self.columns else [*self.columns, col_name]
        return FakeDataFrame(
            columns=cols,
            added={**self.added, col_name: expr},
            dropped=list(self.dropped),
        )

    def drop(self, col_name: str) -> FakeDataFrame:
        return FakeDataFrame(
            columns=[c for c in self.columns if c != col_name],
            added=dict(self.added),
            dropped=[*self.dropped, col_name],
        )


def test_apply_spark_tuning_sets_aqe_shuffle_and_memory() -> None:
    spark = FakeSpark()
    config = SparkTuningConfig(
        shuffle_partitions=512,
        skew_join_factor=8,
        executor_memory="16g",
        executor_memory_overhead="4g",
    )
    apply_spark_tuning(spark, config)

    assert spark.conf.entries["spark.sql.adaptive.enabled"] == "true"
    assert spark.conf.entries["spark.sql.adaptive.skewJoin.enabled"] == "true"
    assert spark.conf.entries["spark.sql.adaptive.skewJoin.skewedPartitionFactor"] == "8"
    assert spark.conf.entries["spark.sql.shuffle.partitions"] == "512"
    assert spark.conf.entries["spark.executor.memory"] == "16g"
    assert spark.conf.entries["spark.executor.memoryOverhead"] == "4g"


def test_key_salting_and_unsalting_transforms(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "pyspark.sql.functions.expr",
        lambda expression: {"expression": expression},
    )
    df = FakeDataFrame(columns=["user_id", "amount"])
    salted: Any = KeySaltingTransform(["user_id"], salt_buckets=32).transform(df)  # type: ignore[arg-type]
    assert "_salt" in salted.columns
    assert salted.added["_salt"] == {"expression": "pmod(abs(hash(user_id)), 32)"}

    unsalted: Any = SaltUnsaltingTransform().transform(salted)
    assert "_salt" not in unsalted.columns
    assert unsalted.dropped == ["_salt"]


def test_tuning_validation_errors() -> None:
    with pytest.raises(ValueError, match="shuffle_partitions must be positive"):
        SparkTuningConfig(shuffle_partitions=0)
    with pytest.raises(ValueError, match="key_columns must be non-empty"):
        KeySaltingTransform([])
    with pytest.raises(ValueError, match="salt_buckets must be greater than 1"):
        KeySaltingTransform(["id"], salt_buckets=1)
