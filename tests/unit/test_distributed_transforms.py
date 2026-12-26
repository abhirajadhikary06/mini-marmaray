"""Unit tests for distributed lazy transform helpers."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import pytest

from mini_marmaray.common.distributed import (
    ArrowUDFTransform,
    FilterExprTransform,
    NativeColumnTransform,
    RenameColumnsTransform,
    ScalarUDFTransform,
    SelectColumnsTransform,
    TransformPipeline,
)


@dataclass
class FakeDataFrame:
    columns: list[str]
    ops: list[str] = field(default_factory=list)

    def select(self, *cols: str) -> FakeDataFrame:
        return FakeDataFrame(list(cols), [*self.ops, f"select({','.join(cols)})"])

    def withColumnRenamed(self, existing: str, new: str) -> FakeDataFrame:
        cols = [new if c == existing else c for c in self.columns]
        return FakeDataFrame(cols, [*self.ops, f"rename({existing}->{new})"])

    def filter(self, condition: str) -> FakeDataFrame:
        return FakeDataFrame(list(self.columns), [*self.ops, f"filter({condition})"])

    def withColumn(self, col_name: str, expr: Any) -> FakeDataFrame:
        cols = self.columns if col_name in self.columns else [*self.columns, col_name]
        return FakeDataFrame(cols, [*self.ops, f"withColumn({col_name}={expr})"])


def test_transform_pipeline_chains_native_and_arrow_udf() -> None:
    df = FakeDataFrame(columns=["id", "raw_name", "amount"])
    pipeline = TransformPipeline(
        [
            FilterExprTransform("amount > 0"),
            RenameColumnsTransform({"raw_name": "name", "missing": "ignored"}),
            NativeColumnTransform("amount_taxed", lambda: "amount * 1.18"),
            ArrowUDFTransform(
                output_column="name_norm",
                input_columns=["name"],
                udf=lambda col: f"arrow_udf({col})",
            ),
            SelectColumnsTransform(["id", "name", "name_norm", "amount_taxed"]),
        ]
    )

    result: Any = pipeline.transform(df)
    assert result.columns == ["id", "name", "name_norm", "amount_taxed"]
    assert result.ops == [
        "filter(amount > 0)",
        "rename(raw_name->name)",
        "withColumn(amount_taxed=amount * 1.18)",
        "withColumn(name_norm=arrow_udf(name))",
        "select(id,name,name_norm,amount_taxed)",
    ]


def test_transform_validation_errors() -> None:
    with pytest.raises(ValueError, match="columns must be non-empty"):
        SelectColumnsTransform([])
    with pytest.raises(ValueError, match="condition must be non-empty"):
        FilterExprTransform("   ")
    with pytest.raises(ValueError, match="column_name must be non-empty"):
        NativeColumnTransform("", lambda: "x")  # type: ignore[return-value]
    with pytest.raises(ValueError, match="input_columns must be non-empty"):
        ArrowUDFTransform("out", [], lambda x: x)


def test_udf_input_validation_errors() -> None:
    with pytest.raises(ValueError, match="Duplicate input column"):
        ArrowUDFTransform("out", ["a", "a"], lambda x: x)
    with pytest.raises(ValueError, match="input_columns entry must be non-empty"):
        ArrowUDFTransform("out", [" "], lambda x: x)
    with pytest.raises(TypeError, match="udf must be callable"):
        ArrowUDFTransform("out", ["a"], "not_callable")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="Missing required input columns"):
        ArrowUDFTransform("out", ["missing"], lambda x: x).transform(
            FakeDataFrame(columns=["id"])  # type: ignore[arg-type]
        )


def test_scalar_and_arrow_udf_spark_integration() -> None:
    pyspark_sql = pytest.importorskip("pyspark.sql")
    pd = pytest.importorskip("pandas")
    F = pyspark_sql.functions
    T = pyspark_sql.types

    spark = (
        pyspark_sql.SparkSession.builder.master("local[1]")
        .appName("test-distributed-transforms")
        .getOrCreate()
    )
    try:
        df = spark.createDataFrame([(1, "alice"), (2, "bob")], ["id", "name"])

        scalar_step = ScalarUDFTransform(
            output_column="greeting",
            input_columns=["name"],
            udf=lambda name: f"hi_{name}",
            return_type=T.StringType(),
            allow_null_output=False,
        )
        arrow_step = ArrowUDFTransform(
            output_column="name_upper",
            input_columns=["name"],
            udf=lambda s: s.str.upper(),
            return_type=T.StringType(),
            kind="pandas_arrow",
            allow_null_output=False,
        )

        out = TransformPipeline([scalar_step, arrow_step]).transform(df)
        rows = sorted((r["id"], r["greeting"], r["name_upper"]) for r in out.collect())
        assert rows == [(1, "hi_alice", "ALICE"), (2, "hi_bob", "BOB")]
        assert pd is not None
        assert F is not None
    finally:
        spark.stop()
