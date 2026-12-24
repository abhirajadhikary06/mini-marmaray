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
