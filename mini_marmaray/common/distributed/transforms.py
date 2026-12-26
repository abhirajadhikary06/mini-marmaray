"""Distributed lazy transformations using PySpark native expressions and Arrow UDFs."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, cast

from mini_marmaray.common.distributed.contract import IDistributedTransform

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame

UDFKind = Literal["scalar", "pandas_arrow"]


def _validate_column_name(name: str, label: str) -> str:
    if not isinstance(name, str) or not name.strip():
        raise ValueError(f"{label} must be non-empty")
    return name


def _validate_input_columns(input_columns: Sequence[str]) -> list[str]:
    if not input_columns:
        raise ValueError("input_columns must be non-empty")
    cleaned: list[str] = []
    seen: set[str] = set()
    for col in input_columns:
        _validate_column_name(col, "input_columns entry")
        if col in seen:
            raise ValueError(f"Duplicate input column: {col!r}")
        seen.add(col)
        cleaned.append(col)
    return cleaned


def _validate_dataframe_columns(dataframe: DataFrame, required: Sequence[str]) -> None:
    cols = getattr(dataframe, "columns", None)
    if cols is None:
        return
    available = set(cols)
    missing = [col for col in required if col not in available]
    if missing:
        raise ValueError(f"Missing required input columns: {', '.join(missing)}")


@dataclass(frozen=True)
class UDFSpec:
    """Declarative specification for a scalar or Pandas/Arrow UDF."""

    func: Callable[..., Any]
    return_type: Any = None
    kind: UDFKind = "pandas_arrow"
    pandas_udf_type: Any = None

    def __post_init__(self) -> None:
        if not callable(self.func):
            raise TypeError("udf must be callable")
        if self.kind not in ("scalar", "pandas_arrow"):
            raise ValueError(f"Unsupported UDF kind: {self.kind!r}")


class SelectColumnsTransform(IDistributedTransform):
    """Selects a subset of columns lazily."""

    def __init__(self, columns: Sequence[str]) -> None:
        self._columns = _validate_input_columns(columns)

    def transform(self, dataframe: DataFrame) -> DataFrame:
        _validate_dataframe_columns(dataframe, self._columns)
        return dataframe.select(*self._columns)


class RenameColumnsTransform(IDistributedTransform):
    """Renames columns according to ``mapping`` (old_name -> new_name)."""

    def __init__(self, mapping: Mapping[str, str]) -> None:
        for old_name, new_name in mapping.items():
            _validate_column_name(old_name, "source column")
            _validate_column_name(new_name, "target column")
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
        _validate_column_name(condition, "condition")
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
        _validate_column_name(column_name, "column_name")
        if not callable(expr_builder):
            raise TypeError("expr_builder must be callable")
        self._column_name = column_name
        self._expr_builder = expr_builder

    def transform(self, dataframe: DataFrame) -> DataFrame:
        expr = self._expr_builder()
        if expr is None:
            raise ValueError("expr_builder returned None")
        return dataframe.withColumn(self._column_name, expr)


class ScalarUDFTransform(IDistributedTransform):
    """Applies a row-wise scalar Python/Spark UDF with input and output checks."""

    def __init__(
        self,
        output_column: str,
        input_columns: Sequence[str],
        udf: Callable[..., Any],
        *,
        return_type: Any = None,
        allow_null_output: bool = True,
    ) -> None:
        self._output_column = _validate_column_name(output_column, "output_column")
        self._input_columns = _validate_input_columns(input_columns)
        if not callable(udf):
            raise TypeError("udf must be callable")
        self._udf = udf
        self._return_type = return_type
        self._allow_null_output = allow_null_output

    def _resolve_udf(self) -> Callable[..., Any]:
        if self._return_type is None:
            return self._udf
        from pyspark.sql import functions as F

        return cast(Callable[..., Any], F.udf(self._udf, self._return_type))

    def transform(self, dataframe: DataFrame) -> DataFrame:
        _validate_dataframe_columns(dataframe, self._input_columns)
        from pyspark.sql import functions as F

        fn = self._resolve_udf()
        cols = (
            [F.col(name) for name in self._input_columns]
            if hasattr(dataframe, "sparkSession")
            else self._input_columns
        )
        expr = fn(*cols)
        result = dataframe.withColumn(self._output_column, expr)
        _validate_dataframe_columns(result, [self._output_column])
        if not self._allow_null_output and hasattr(result, "sparkSession"):
            null_count = result.filter(F.col(self._output_column).isNull()).limit(1).count()
            if null_count > 0:
                raise ValueError(f"UDF produced NULL in output column {self._output_column!r}")
        return result


class ArrowUDFTransform(IDistributedTransform):
    """Escape hatch for vectorized Arrow/Pandas UDF or scalar UDF transformations.

    Use only when logic cannot be expressed cleanly with native PySpark SQL
    expressions. Supports both pre-wrapped Spark UDFs and raw Python callables
    registered via ``pandas_udf`` or ``udf``.
    """

    def __init__(
        self,
        output_column: str,
        input_columns: Sequence[str],
        udf: Callable[..., Any],
        *,
        return_type: Any = None,
        kind: UDFKind = "pandas_arrow",
        pandas_udf_type: Any = None,
        allow_null_output: bool = True,
    ) -> None:
        self._output_column = _validate_column_name(output_column, "output_column")
        self._input_columns = _validate_input_columns(input_columns)
        spec = UDFSpec(
            func=udf,
            return_type=return_type,
            kind=kind,
            pandas_udf_type=pandas_udf_type,
        )
        self._spec = spec
        self._udf = spec.func
        self._return_type = spec.return_type
        self._kind = spec.kind
        self._pandas_udf_type = spec.pandas_udf_type
        self._allow_null_output = allow_null_output

    def _resolve_udf(self, dataframe: DataFrame) -> Callable[..., Any]:
        if self._return_type is None:
            return self._udf
        from pyspark.sql import functions as F

        if self._kind == "scalar":
            return cast(Callable[..., Any], F.udf(self._udf, self._return_type))
        pandas_udf = cast(Callable[..., Any], F.pandas_udf)
        if self._pandas_udf_type is not None:
            registered_udf = pandas_udf(
                self._udf,
                returnType=self._return_type,
                functionType=self._pandas_udf_type,
            )
            return cast(Callable[..., Any], registered_udf)
        if not hasattr(dataframe, "sparkSession"):
            return self._udf
        return cast(
            Callable[..., Any],
            pandas_udf(self._udf, returnType=self._return_type),
        )

    def transform(self, dataframe: DataFrame) -> DataFrame:
        _validate_dataframe_columns(dataframe, self._input_columns)
        fn = self._resolve_udf(dataframe)
        if hasattr(dataframe, "sparkSession"):
            from pyspark.sql import functions as F

            args: Sequence[Any] = [F.col(name) for name in self._input_columns]
        else:
            args = self._input_columns
        expr = fn(*args)
        result = dataframe.withColumn(self._output_column, expr)
        _validate_dataframe_columns(result, [self._output_column])
        if not self._allow_null_output and hasattr(result, "sparkSession"):
            from pyspark.sql import functions as F

            null_count = result.filter(F.col(self._output_column).isNull()).limit(1).count()
            if null_count > 0:
                raise ValueError(f"UDF produced NULL in output column {self._output_column!r}")
        return result


class TransformPipeline(IDistributedTransform):
    """Composes multiple ``IDistributedTransform`` steps lazily in order."""

    def __init__(self, steps: Sequence[IDistributedTransform]) -> None:
        self._steps = list(steps)

    def transform(self, dataframe: DataFrame) -> DataFrame:
        result: Any = dataframe
        for step in self._steps:
            result = step.transform(result)
        return result  # type: ignore[no-any-return]
