"""Distributed lazy transformations using PySpark native expressions and Arrow UDFs."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from mini_marmaray.common.distributed.contract import IDistributedTransform

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame


class SelectColumnsTransform(IDistributedTransform):
    """Selects a subset of columns lazily."""

    def __init__(self, columns: Sequence[str]) -> None:
        if not columns:
            raise ValueError("columns must be non-empty")
        self._columns = list(columns)

    def transform(self, dataframe: DataFrame) -> DataFrame:
        return dataframe.select(*self._columns)


class RenameColumnsTransform(IDistributedTransform):
    """Renames columns according to ``mapping`` (old_name -> new_name)."""

    def __init__(self, mapping: Mapping[str, str]) -> None:
        self._mapping = dict(mapping)

    def transform(self, dataframe: DataFrame) -> DataFrame:
        result = dataframe
        for old_name, new_name in self._mapping.items():
            if old_name in result.columns:
                result = result.withColumnRenamed(old_name, new_name)
        return result


class FilterExprTransform(IDistributedTransform):
    """Filters rows using a Spark SQL expression string (native Catalyst execution)."""

    def __init__(self, condition: str) -> None:
        if not condition.strip():
            raise ValueError("condition must be non-empty")
        self._condition = condition

    def transform(self, dataframe: DataFrame) -> DataFrame:
        return dataframe.filter(self._condition)


class NativeColumnTransform(IDistributedTransform):
    """Adds or replaces columns using a PySpark native Column expression builder.

    Preferred default over UDFs because expressions run entirely inside the JVM
    via Catalyst/Tungsten with zero Python serialization overhead.
    """

    def __init__(
        self,
        column_name: str,
        expr_builder: Callable[[], Column],
    ) -> None:
        if not column_name.strip():
            raise ValueError("column_name must be non-empty")
        self._column_name = column_name
        self._expr_builder = expr_builder

    def transform(self, dataframe: DataFrame) -> DataFrame:
        return dataframe.withColumn(self._column_name, self._expr_builder())


class ArrowUDFTransform(IDistributedTransform):
    """Escape hatch for vectorized Arrow/Pandas UDF transformations.

    Use only when logic cannot be expressed cleanly with native PySpark SQL
    expressions. Expects a callable compatible with ``pyspark.sql.functions.pandas_udf``
    (operating on ``pandas.Series`` / Arrow batches).
    """

    def __init__(
        self,
        output_column: str,
        input_columns: Sequence[str],
        udf: Callable[..., Column],
    ) -> None:
        if not output_column.strip():
            raise ValueError("output_column must be non-empty")
        if not input_columns:
            raise ValueError("input_columns must be non-empty")
        self._output_column = output_column
        self._input_columns = list(input_columns)
        self._udf = udf

    def transform(self, dataframe: DataFrame) -> DataFrame:
        return dataframe.withColumn(self._output_column, self._udf(*self._input_columns))


class TransformPipeline(IDistributedTransform):
    """Composes multiple ``IDistributedTransform`` steps lazily in order."""

    def __init__(self, steps: Sequence[IDistributedTransform]) -> None:
        self._steps = list(steps)

    def transform(self, dataframe: DataFrame) -> DataFrame:
        result: Any = dataframe
        for step in self._steps:
            result = step.transform(result)
        return result  # type: ignore[no-any-return]
