"""ForkOperator for splitting valid and invalid records or DataFrames."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Any

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


@dataclass
class ForkError[T]:
    """Represents a record diverted to the error branch."""

    record: T
    reason: str
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class ForkResult[T]:
    """Result of forking an iterable stream into valid and error branches."""

    valid: list[T] = field(default_factory=list)
    errors: list[ForkError[T]] = field(default_factory=list)


class ForkOperator:
    """Partitions records or Spark DataFrames into valid and error outputs."""

    def fork_records[T](
        self,
        records: Iterable[T],
        is_valid: Callable[[T], bool],
    ) -> ForkResult[T]:
        """Split ``records`` into valid items and ``ForkError`` entries."""
        result: ForkResult[T] = ForkResult()

        for record in records:
            try:
                if is_valid(record):
                    result.valid.append(record)
                else:
                    result.errors.append(
                        ForkError(record=record, reason="Predicate returned False")
                    )
            except Exception as exc:  # noqa: BLE001
                result.errors.append(ForkError(record=record, reason=str(exc)))

        return result

    def fork_dataframe(
        self,
        df: DataFrame,
        valid_condition: Column,
        error_reason: str = "Failed validation condition",
        error_col: str = "_fork_error",
    ) -> tuple[DataFrame, DataFrame]:
        """Split a Spark DataFrame into ``(valid_df, error_df)`` with NULLs routed to errors."""
        safe_condition = F.coalesce(valid_condition, F.lit(False))
        valid_df = df.filter(safe_condition)
        error_df = df.filter(~safe_condition).withColumn(error_col, F.lit(error_reason))
        return valid_df, error_df
