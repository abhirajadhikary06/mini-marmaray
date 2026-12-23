"""Idempotency tracking built on top of MetadataManager."""

from __future__ import annotations

from collections.abc import Callable

from mini_marmaray.common.metadata.metadata_manager import MetadataManager

PROCESSED_KEYS_FIELD = "processed_idempotency_keys"


class IdempotencyTracker:
    """Prevents duplicate execution of already-committed batch keys."""

    def __init__(self, metadata_manager: MetadataManager) -> None:
        self._metadata = metadata_manager

    def _load_keys(self) -> list[str]:
        data = self._metadata.load_metadata()
        raw_keys = data.get(PROCESSED_KEYS_FIELD, [])
        if not isinstance(raw_keys, list):
            return []
        return [str(k) for k in raw_keys]

    def has_processed(self, key: str) -> bool:
        """Return True if ``key`` has already been committed."""
        return key in self._load_keys()

    def mark_processed(self, key: str) -> None:
        """Record ``key`` as committed and persist metadata atomically."""
        keys = self._load_keys()
        if key not in keys:
            keys.append(key)
            self._metadata.set(PROCESSED_KEYS_FIELD, keys)
            self._metadata.save_metadata()

    def run_once[T](self, key: str, operation: Callable[[], T]) -> tuple[bool, T | None]:
        """Run ``operation`` only if ``key`` has not been processed yet.

        Returns ``(executed, result)`` where ``executed`` is False when skipped.
        """
        if self.has_processed(key):
            return False, None
        result = operation()
        self.mark_processed(key)
        return True, result
