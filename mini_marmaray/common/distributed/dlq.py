"""Distributed Dead-Letter Queue (DLQ) and quarantine routing for malformed records."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from pyspark.sql import functions as F

from mini_marmaray.common.distributed.contract import IDistributedSink

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


@dataclass(frozen=True)
class QuarantineResult:
    """Result of splitting a lazy DataFrame into valid and quarantined subsets."""

    valid: DataFrame
    quarantined: DataFrame


@dataclass(frozen=True)
class DLQPolicy:
    """Validation rule controlling which records pass vs. go to quarantine."""

    valid_condition: str
    error_reason: str = "validation_failed"
    error_column: str = "_dlq_error_reason"

    def __post_init__(self) -> None:
        if not self.valid_condition.strip():
            raise ValueError("valid_condition must be non-empty")
        if not self.error_reason.strip():
            raise ValueError("error_reason must be non-empty")
        if not self.error_column.strip():
            raise ValueError("error_column must be non-empty")


class QuarantineRouter:
    """Splits a lazy DataFrame into valid and malformed subsets without collecting."""

    def __init__(self, policy: DLQPolicy) -> None:
        self._policy = policy

    def split(self, dataframe: DataFrame) -> QuarantineResult:
        """Return lazy ``valid`` and ``quarantined`` DataFrames.

        Rows where ``valid_condition`` evaluates to ``False`` or ``NULL``
        (unknown) are routed to ``quarantined`` with ``error_column`` populated.
        """
        condition = F.coalesce(F.expr(self._policy.valid_condition), F.lit(False))
        valid_df = dataframe.filter(condition)
        quarantined_df = dataframe.filter(~condition).withColumn(
            self._policy.error_column,
            F.lit(self._policy.error_reason),
        )
        return QuarantineResult(valid=valid_df, quarantined=quarantined_df)


class DLQWriter:
    """Routes valid records to the primary sink and malformed records to the DLQ sink."""

    def __init__(
        self,
        router: QuarantineRouter,
        primary_sink: IDistributedSink,
        dlq_sink: IDistributedSink,
    ) -> None:
        self._router = router
        self._primary_sink = primary_sink
        self._dlq_sink = dlq_sink

    def route_and_write(self, dataframe: DataFrame) -> QuarantineResult:
        """Split ``dataframe`` lazily and write both branches to their respective sinks."""
        result = self._router.split(dataframe)
        self._primary_sink.write(result.valid)
        self._dlq_sink.write(result.quarantined)
        return result
    