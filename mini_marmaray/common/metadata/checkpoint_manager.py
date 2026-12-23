"""Checkpointing and recovery helpers built on top of MetadataManager."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from mini_marmaray.common.metadata.metadata_manager import MetadataManager

CHECKPOINT_KEY = "checkpoint"


@dataclass
class Checkpoint:
    """Represents a committed pipeline progress checkpoint."""

    run_id: str
    last_offset: int
    status: str = "committed"
    updated_at: str = field(default_factory=lambda: datetime.now(UTC).isoformat())
    extra: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "last_offset": self.last_offset,
            "status": self.status,
            "updated_at": self.updated_at,
            "extra": dict(self.extra),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Checkpoint:
        return cls(
            run_id=str(data["run_id"]),
            last_offset=int(data["last_offset"]),
            status=str(data.get("status", "committed")),
            updated_at=str(data.get("updated_at", datetime.now(UTC).isoformat())),
            extra=dict(data.get("extra", {})),
        )


class CheckpointManager:
    """Saves checkpoints after commit and resolves recovery offsets on restart."""

    def __init__(self, metadata_manager: MetadataManager) -> None:
        self._metadata = metadata_manager

    def save_checkpoint(
        self,
        run_id: str,
        last_offset: int,
        extra: dict[str, Any] | None = None,
    ) -> Checkpoint:
        """Persist a committed checkpoint via the underlying MetadataManager."""
        checkpoint = Checkpoint(
            run_id=run_id,
            last_offset=last_offset,
            status="committed",
            extra=dict(extra or {}),
        )
        self._metadata.set(CHECKPOINT_KEY, checkpoint.to_dict())
        self._metadata.save_metadata()
        return checkpoint

    def load_checkpoint(self) -> Checkpoint | None:
        """Load the latest saved checkpoint, or ``None`` if no run has committed yet."""
        data = self._metadata.load_metadata()
        raw_checkpoint = data.get(CHECKPOINT_KEY)
        if not isinstance(raw_checkpoint, dict):
            return None
        return Checkpoint.from_dict(raw_checkpoint)

    def get_recovery_offset(self, default_offset: int = 0) -> int:
        """Return the last committed offset to resume from (or ``default_offset``)."""
        checkpoint = self.load_checkpoint()
        if checkpoint is None or checkpoint.status != "committed":
            return default_offset
        return checkpoint.last_offset
