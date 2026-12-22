"""Unit tests for Spark DataFrame transformation pipeline."""

from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from mini_marmaray.common.configuration.configuration import Configuration
from mini_marmaray.common.transformations.dataframe_transforms import (
    ColumnRenameTransform,
    ColumnSelectionTransform,
    DropColumnsTransform,
    IngestionTimestampTransform,
    SparkTransformationPipeline,
)
from mini_marmaray.utilities.spark_utils import get_spark_session


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    cfg = Configuration({"spark.app.name": "mini-marmaray-transforms", "spark.master": "local[1]"})
    session = get_spark_session(cfg)
    yield session
    session.stop()


def test_transformation_pipeline_order(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [
            (1, "Alice", "secret"),
            (2, "Bob", "secret"),
        ],
        ["id", "full_name", "token"],
    )

    pipeline = SparkTransformationPipeline(
        [
            DropColumnsTransform(["token"]),
            ColumnRenameTransform({"full_name": "name"}),
            IngestionTimestampTransform("_ingested_at"),
            ColumnSelectionTransform(["id", "name", "_ingested_at"]),
        ]
    )

    result = pipeline.run(df)

    assert result.columns == ["id", "name", "_ingested_at"]
    assert result.count() == 2
    assert result.filter("_ingested_at IS NULL").count() == 0
