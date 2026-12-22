"""Unit tests for CommitableSink and ParquetDataFrameSink."""

from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from mini_marmaray.common.configuration.configuration import Configuration
from mini_marmaray.common.sinks.commitable_sink import ParquetDataFrameSink
from mini_marmaray.utilities.spark_utils import get_spark_session


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    cfg = Configuration({"spark.app.name": "mini-marmaray-sink", "spark.master": "local[1]"})
    session = get_spark_session(cfg)
    yield session
    session.stop()


def test_staged_write_and_commit(spark: SparkSession, tmp_path: Path) -> None:
    out_dir = tmp_path / "orders_parquet"
    sink = ParquetDataFrameSink(out_dir)

    df = spark.createDataFrame([(1, "paid"), (2, "pending")], ["id", "status"])

    sink.prepare()
    sink.write(df)
    result = sink.commit()

    assert result.committed is True
    assert result.records_written == 2
    assert out_dir.exists()

    read_back = spark.read.parquet(str(out_dir))
    assert read_back.count() == 2


def test_abort_cleans_staging(spark: SparkSession, tmp_path: Path) -> None:
    out_dir = tmp_path / "orders_aborted"
    sink = ParquetDataFrameSink(out_dir)

    df = spark.createDataFrame([(1, "paid")], ["id", "status"])
    sink.prepare()
    sink.write(df)
    sink.abort()

    assert not out_dir.exists()
    assert not (tmp_path / ".staging_orders_aborted").exists()
