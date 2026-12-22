"""Smoke tests for initial PySpark DataFrame integration."""

from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from mini_marmaray.common.configuration.configuration import Configuration
from mini_marmaray.common.sinks.in_memory_sink import InMemorySink
from mini_marmaray.common.sources.in_memory_source import InMemorySource
from mini_marmaray.utilities.spark_utils import get_spark_session


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    cfg = Configuration({"spark.app.name": "mini-marmaray-test", "spark.master": "local[1]"})
    session = get_spark_session(cfg)
    yield session
    session.stop()


def test_avro_payload_to_dataframe(spark: SparkSession) -> None:
    raw_records = [
        {"id": 1, "name": "Alice"},
        {"id": 2, "name": "Bob"},
    ]
    source = InMemorySource(raw_records)
    sink = InMemorySink()
    sink.write(source.get_data())

    rows = [payload.to_dict() for payload in sink.records]
    df = spark.createDataFrame(rows)

    assert df.count() == 2
    assert set(df.columns) == {"id", "name"}
    assert df.filter(df["id"] == 1).collect()[0]["name"] == "Alice"
