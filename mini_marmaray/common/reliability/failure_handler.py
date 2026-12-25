"""Failure handling, cleanup hooks, and failure state persistence."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from mini_marmaray.common.metadata.metadata_manager import MetadataManager

LAST_FAILURE_KEY = "last_failure"


@dataclass(frozen=True)
class FailureRecord:
    """Structured record describing a terminal pipeline failure."""

    stage: str
    error_type: str
    message: str
    run_id: str
    occurred_at: str = field(default_factory=lambda: datetime.now(UTC).isoformat())
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "stage": self.stage,
            "error_type": self.error_type,
            "message": self.message,
            "run_id": self.run_id,
            "occurred_at": self.occurred_at,
            "metadata": dict(self.metadata),
        }


class FailureHandler:
    """Records terminal failures and runs optional cleanup callbacks (e.g., sink abort)."""

    def __init__(self, metadata_manager: MetadataManager) -> None:
        self._metadata = metadata_manager

    def handle_failure(
        self,
        stage: str,
        run_id: str,
        error: BaseException,
        cleanup: Callable[[], None] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> FailureRecord:
        """Persist a ``FailureRecord`` first, then run ``cleanup`` and retain any cleanup error."""
        failure_metadata = dict(metadata or {})
        record = FailureRecord(
            stage=stage,
            error_type=type(error).__name__,
            message=str(error),
            run_id=run_id,
            metadata=failure_metadata,
        )
        self._metadata.set(LAST_FAILURE_KEY, record.to_dict())
        self._metadata.save_metadata()

        if cleanup is not None:
            try:
                cleanup()
            except Exception as cleanup_exc:  # noqa: BLE001
                updated_metadata = {
                    **failure_metadata,
                    "cleanup_error": {
                        "error_type": type(cleanup_exc).__name__,
                        "message": str(cleanup_exc),
                    },
                }
                record = FailureRecord(
                    stage=stage,
                    error_type=record.error_type,
                    message=record.message,
                    run_id=run_id,
                    occurred_at=record.occurred_at,
                    metadata=updated_metadata,
                )
                self._metadata.set(LAST_FAILURE_KEY, record.to_dict())
                self._metadata.save_metadata()

        return record
    