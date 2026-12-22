"""Processors for handling valid and error branches produced by ForkOperator."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from mini_marmaray.common.forkoperator.fork_operator import ForkError


@dataclass
class ErrorRecordEnvelope[T]:
    """Structured quarantine record for failed or rejected items."""

    record: T
    reason: str
    recorded_at: str = field(default_factory=lambda: datetime.now(UTC).isoformat())
    metadata: dict[str, Any] = field(default_factory=dict)


class ValidRecordProcessor:
    """Applies optional normalization or enrichment to valid records."""

    def process_records[T](
        self,
        records: Iterable[T],
        transform: Callable[[T], T] | None = None,
    ) -> list[T]:
        """Return valid records, optionally transformed one by one."""
        if transform is None:
            return list(records)
        return [transform(record) for record in records]

    def process_dataframe(
        self,
        df: DataFrame,
        valid_condition: Column,
        processed_col: str | None = None,
    ) -> DataFrame:
        """Filter to valid rows (treating NULL conditions as invalid) and optionally tag them."""
        safe_condition = F.coalesce(valid_condition, F.lit(False))
        filtered = df.filter(safe_condition)
        if processed_col:
            return filtered.withColumn(processed_col, F.lit(True))
        return filtered


class ErrorRecordProcessor:
    """Formats, counts, and routes error records for quarantine or inspection."""

    def process_errors[T](
        self,
        errors: Iterable[ForkError[T]],
    ) -> list[ErrorRecordEnvelope[T]]:
        """Wrap ``ForkError`` entries in timestamped quarantine envelopes."""
        return [
            ErrorRecordEnvelope(
                record=err.record,
                reason=err.reason,
                metadata=dict(err.metadata),
            )
            for err in errors
        ]

    def process_dataframe(
        self,
        df: DataFrame,
        valid_condition: Column,
        error_reason: str = "Failed validation condition",
        error_col: str = "_fork_error",
    ) -> DataFrame:
        """Route invalid and NULL-condition rows to an error DataFrame with a reason column."""
        safe_condition = F.coalesce(valid_condition, F.lit(False))
        return df.filter(~safe_condition).withColumn(error_col, F.lit(error_reason))
