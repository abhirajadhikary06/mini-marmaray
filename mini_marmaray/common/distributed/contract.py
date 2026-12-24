"""Distributed data plane contracts backed by lazy PySpark DataFrames."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


@dataclass(frozen=True)
class DistributedDataset:
    """Metadata envelope around a lazy distributed DataFrame."""

    name: str
    dataframe: DataFrame
    partition_columns: tuple[str, ...] = ()
    watermark: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise ValueError("Dataset name must be non-empty")

    def with_dataframe(self, dataframe: DataFrame) -> DistributedDataset:
        """Return a new envelope pointing to a transformed lazy DataFrame."""
        return DistributedDataset(
            name=self.name,
            dataframe=dataframe,
            partition_columns=self.partition_columns,
            watermark=self.watermark,
            metadata=dict(self.metadata),
        )


class IDistributedSource(ABC):
    """Abstract source returning a lazy distributed DataFrame."""

    @abstractmethod
    def read(self) -> DataFrame:
        """Return a lazy DataFrame without triggering driver-side collection."""


class IDistributedTransform(ABC):
    """Abstract lazy transformation over a distributed DataFrame."""

    @abstractmethod
    def transform(self, dataframe: DataFrame) -> DataFrame:
        """Apply lazy DataFrame transformations and return the resulting DataFrame."""


class IDistributedSink(ABC):
    """Abstract sink consuming a lazy distributed DataFrame."""

    @abstractmethod
    def write(self, dataframe: DataFrame) -> None:
        """Persist the distributed DataFrame using the sink's write strategy."""


def validate_required_columns(dataframe: DataFrame, required: Sequence[str]) -> None:
    """Raise ValueError if any required column is missing from ``dataframe``."""
    available = set(dataframe.columns)
    missing = [col for col in required if col not in available]
    if missing:
        raise ValueError(f"Missing required columns: {', '.join(missing)}")
