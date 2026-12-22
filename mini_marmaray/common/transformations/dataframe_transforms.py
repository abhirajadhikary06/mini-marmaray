"""Spark DataFrame transformations for Phase 3 processing."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class DataFrameTransform(ABC):
    """Base contract for a single PySpark DataFrame transformation step."""

    @abstractmethod
    def transform(self, df: DataFrame) -> DataFrame:
        """Apply the transformation to ``df`` and return the resulting DataFrame."""


class ColumnSelectionTransform(DataFrameTransform):
    """Projects a subset of columns from a DataFrame."""

    def __init__(self, columns: Sequence[str]) -> None:
        if not columns:
            raise ValueError("columns must not be empty")
        self._columns = list(columns)

    def transform(self, df: DataFrame) -> DataFrame:
        return df.select(*self._columns)


class ColumnRenameTransform(DataFrameTransform):
    """Renames columns using an ``old_name -> new_name`` mapping."""

    def __init__(self, mapping: Mapping[str, str]) -> None:
        self._mapping = dict(mapping)

    def transform(self, df: DataFrame) -> DataFrame:
        result = df
        for old_name, new_name in self._mapping.items():
            if old_name in result.columns:
                result = result.withColumnRenamed(old_name, new_name)
        return result


class DropColumnsTransform(DataFrameTransform):
    """Drops specified columns if they exist in the DataFrame."""

    def __init__(self, columns: Sequence[str]) -> None:
        self._columns = set(columns)

    def transform(self, df: DataFrame) -> DataFrame:
        existing = [col for col in df.columns if col not in self._columns]
        return df.select(*existing) if existing else df


class IngestionTimestampTransform(DataFrameTransform):
    """Appends a UTC ingestion timestamp column."""

    def __init__(self, column_name: str = "_ingested_at") -> None:
        self._column_name = column_name

    def transform(self, df: DataFrame) -> DataFrame:
        return df.withColumn(self._column_name, F.current_timestamp())


class SparkTransformationPipeline:
    """Executes an ordered chain of ``DataFrameTransform`` steps."""

    def __init__(self, transforms: Sequence[DataFrameTransform] | None = None) -> None:
        self._transforms: list[DataFrameTransform] = list(transforms or [])

    def add(self, step: DataFrameTransform) -> SparkTransformationPipeline:
        """Append a transformation step and return ``self`` for chaining."""
        self._transforms.append(step)
        return self

    def run(self, df: DataFrame) -> DataFrame:
        """Apply all registered transforms sequentially."""
        current = df
        for step in self._transforms:
            current = step.transform(current)
        return current
