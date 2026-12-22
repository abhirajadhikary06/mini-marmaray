"""Unit tests for ValidRecordProcessor and ErrorRecordProcessor."""

from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from mini_marmaray.common.configuration.configuration import Configuration
from mini_marmaray.common.forkoperator.fork_operator import ForkError
from mini_marmaray.common.forkoperator.record_processors import (
    ErrorRecordProcessor,
    ValidRecordProcessor,
)
from mini_marmaray.utilities.spark_utils import get_spark_session


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    cfg = Configuration({"spark.app.name": "mini-marmaray-processors", "spark.master": "local[1]"})
    session = get_spark_session(cfg)
    yield session
    session.stop()


def test_valid_and_error_record_processors() -> None:
    valid_proc = ValidRecordProcessor()
    error_proc = ErrorRecordProcessor()

    valid_out = valid_proc.process_records(
        [{"id": 1}, {"id": 2}],
        transform=lambda row: {**row, "status": "valid"},
    )
    assert [row["status"] for row in valid_out] == ["valid", "valid"]

    errors = [ForkError(record={"id": 3}, reason="bad amount", metadata={"partition": 0})]
    envelopes = error_proc.process_errors(errors)
    assert len(envelopes) == 1
    assert envelopes[0].reason == "bad amount"
    assert envelopes[0].metadata == {"partition": 0}
    assert envelopes[0].recorded_at


def test_dataframe_processors_handle_nulls(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [
            (1, 100),
            (2, -5),
            (3, None),
        ],
        ["id", "amount"],
    )
    condition = F.col("amount") > 0

    valid_df = ValidRecordProcessor().process_dataframe(df, condition, processed_col="_is_valid")
    error_df = ErrorRecordProcessor().process_dataframe(
        df,
        condition,
        error_reason="invalid_amount",
    )

    assert valid_df.count() == 1
    assert valid_df.collect()[0]["id"] == 1
    assert error_df.count() == 2
    assert {row["_fork_error"] for row in error_df.collect()} == {"invalid_amount"}
