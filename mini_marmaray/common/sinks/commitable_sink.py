"""Sink commit lifecycle abstractions and Spark DataFrame writer."""

from __future__ import annotations

import shutil
import uuid
from abc import abstractmethod
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame

from mini_marmaray.common.sinks.sink import ISink


@dataclass
class CommitResult:
    """Summary of a sink commit operation."""

    committed: bool
    records_written: int
    target: str
    metadata: dict[str, Any] = field(default_factory=dict)


class CommitableSink(ISink):
    """Extends ``ISink`` with staged prepare/commit/abort lifecycle hooks."""

    @abstractmethod
    def prepare(self) -> None:
        """Prepare staging resources before writing."""

    @abstractmethod
    def commit(self) -> CommitResult:
        """Finalize staged data and return commit metadata."""

    @abstractmethod
    def abort(self) -> None:
        """Discard staged data after a failure."""


class ParquetDataFrameSink(CommitableSink):
    """Writes Spark DataFrames to Parquet with explicit staged commit semantics."""

    def __init__(self, output_dir: str | Path, mode: str = "overwrite") -> None:
        self._output_dir = Path(output_dir)
        self._staging_dir = self._output_dir.parent / f".staging_{self._output_dir.name}"
        self._mode = mode
        self._staged_count = 0
        self._prepared = False

    def prepare(self) -> None:
        """Create a clean, unique staging directory for the upcoming write."""
        self.abort()
        run_id = uuid.uuid4().hex
        self._staging_dir = self._output_dir.parent / f".staging_{self._output_dir.name}_{run_id}"
        self._staging_dir.mkdir(parents=True, exist_ok=True)
        self._staged_count = 0
        self._prepared = True

    def write(self, data: Any) -> None:
        """Accept a PySpark ``DataFrame`` and write it to the staging path."""
        if not isinstance(data, DataFrame):
            raise TypeError(f"Expected PySpark DataFrame, got {type(data).__name__}")
        if not self._prepared:
            self.prepare()

        row_count = data.count()
        data.write.mode("overwrite").parquet(str(self._staging_dir))
        self._staged_count += row_count

    def commit(self) -> CommitResult:
        """Promote staged Parquet files to the target output directory safely."""
        if not self._staging_dir.exists():
            return CommitResult(
                committed=False,
                records_written=0,
                target=str(self._output_dir),
                metadata={"reason": "nothing_staged"},
            )

        self._output_dir.parent.mkdir(parents=True, exist_ok=True)

        if self._mode == "overwrite":
            backup_dir: Path | None = None
            if self._output_dir.exists():
                backup_dir = self._output_dir.parent / (
                    f".backup_{self._output_dir.name}_{uuid.uuid4().hex}"
                )
                self._output_dir.replace(backup_dir)

            try:
                self._staging_dir.replace(self._output_dir)
            except Exception:
                if backup_dir is not None and backup_dir.exists() and not self._output_dir.exists():
                    backup_dir.replace(self._output_dir)
                raise
            else:
                if backup_dir is not None and backup_dir.exists():
                    shutil.rmtree(backup_dir)
        else:
            self._output_dir.mkdir(parents=True, exist_ok=True)
            for staged_file in self._staging_dir.rglob("*"):
                if staged_file.is_file():
                    rel = staged_file.relative_to(self._staging_dir)
                    dest = self._output_dir / rel
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    staged_file.replace(dest)

        self.abort()
        return CommitResult(
            committed=True,
            records_written=self._staged_count,
            target=str(self._output_dir),
            metadata={"mode": self._mode},
        )

    def abort(self) -> None:
        """Remove temporary staging files if they exist."""
        if self._staging_dir.exists():
            shutil.rmtree(self._staging_dir)
        self._prepared = False
        