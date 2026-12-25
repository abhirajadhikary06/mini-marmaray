"""Unit tests for ForkOperator on records and Spark DataFrames."""

from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from mini_marmaray.common.configuration.configuration import Configuration
from mini_marmaray.common.forkoperator.fork_operator import ForkOperator
from mini_marmaray.utilities.spark_utils import get_spark_session


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    cfg = Configuration({"spark.app.name": "mini-marmaray-fork", "spark.master": "local[1]"})
    session = get_spark_session(cfg)
    yield session
    session.stop()


def test_fork_records_valid_invalid_and_exception() -> None:
    operator = ForkOperator()
    records = [
        {"id": 1, "amount": 100},
        {"id": 2, "amount": -5},
        {"id": 3, "amount": "bad"},
    ]

    def validate(row: dict[str, object]) -> bool:
        amount = row["amount"]
        if not isinstance(amount, int):
            raise ValueError("amount must be an int")
        return amount > 0

    result = operator.fork_records(records, validate)

    assert len(result.valid) == 1
    assert result.valid[0]["id"] == 1
    assert len(result.errors) == 2
    assert result.errors[0].reason == "Predicate returned False"
    assert "amount must be an int" in result.errors[1].reason


def test_fork_dataframe(spark: SparkSession) -> None:
    operator = ForkOperator()
    df = spark.createDataFrame(
        [
            {"id": 1, "amount": 100},
            {"id": 2, "amount": -5},
            {"id": 3, "amount": 50},
        ]
    )

    valid_df, error_df = operator.fork_dataframe(
        df,
        F.col("amount") > 0,
        error_reason="non_positive",
    )

    assert valid_df.count() == 2
    assert error_df.count() == 1
    assert error_df.collect()[0]["_fork_error"] == "non_positive"


def test_fork_dataframe_routes_null_validation_to_errors(spark) -> None:
    rows = [
        (1, 100),  # valid (True)
        (2, -10),  # invalid (False)
        (3, None),  # unknown (NULL) -> must go to error_df
    ]
    df = spark.createDataFrame(rows, ["id", "amount"])
    operator = ForkOperator()

    valid_df, error_df = operator.fork_dataframe(df, F.col("amount") > 0)

    valid_ids = [row["id"] for row in valid_df.collect()]
    error_rows = error_df.collect()
    error_ids = [row["id"] for row in error_rows]

    assert valid_ids == [1]
    assert sorted(error_ids) == [2, 3]
    assert len(valid_ids) + len(error_ids) == len(rows)
    assert all(row["_fork_error"] == "Failed validation condition" for row in error_rows)


def test_fork_operator_iter_and_chunks() -> None:
    operator = ForkOperator()
    records = (i for i in range(5))  # generator input, not a list

    chunks = list(operator.fork_chunks(records, lambda x: x % 2 == 0, chunk_size=2))
    assert len(chunks) == 3
    assert chunks[0].valid == [0]
    assert [e.record for e in chunks[0].errors] == [1]
    assert chunks[1].valid == [2]
    assert [e.record for e in chunks[1].errors] == [3]
    assert chunks[2].valid == [4]
    assert chunks[2].errors == []
