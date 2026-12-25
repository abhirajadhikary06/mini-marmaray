"""ForkOperator for splitting valid and invalid records or DataFrames."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator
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

    def iter_fork_records[T](
        self,
        records: Iterable[T],
        is_valid: Callable[[T], bool],
    ) -> Iterator[tuple[bool, T | ForkError[T]]]:
        """Lazily yield ``(True, record)`` for valid items or ``(False, ForkError)`` otherwise."""
        for record in records:
            try:
                if is_valid(record):
                    yield True, record
                else:
                    yield False, ForkError(record=record, reason="Predicate returned False")
            except Exception as exc:  # noqa: BLE001
                yield False, ForkError(record=record, reason=str(exc))

    def fork_chunks[T](
        self,
        records: Iterable[T],
        is_valid: Callable[[T], bool],
        chunk_size: int,
    ) -> Iterator[ForkResult[T]]:
        """Yield ``ForkResult`` batches containing at most ``chunk_size`` input records each."""
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")

        current = ForkResult[T]()
        count = 0
        for ok, item in self.iter_fork_records(records, is_valid):
            if ok:
                current.valid.append(item)  # type: ignore[arg-type]
            else:
                current.errors.append(item)  # type: ignore[arg-type]
            count += 1
            if count >= chunk_size:
                yield current
                current = ForkResult[T]()
                count = 0
        if count > 0:
            yield current

    def fork_records[T](
        self,
        records: Iterable[T],
        is_valid: Callable[[T], bool],
    ) -> ForkResult[T]:
        """Split ``records`` into valid items and ``ForkError`` entries."""
        result: ForkResult[T] = ForkResult()
        for ok, item in self.iter_fork_records(records, is_valid):
            if ok:
                result.valid.append(item)  # type: ignore[arg-type]
            else:
                result.errors.append(item)  # type: ignore[arg-type]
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
    