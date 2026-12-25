"""Idempotency tracking built on top of MetadataManager."""

from __future__ import annotations

from collections.abc import Callable

from mini_marmaray.common.metadata.metadata_manager import MetadataManager

PROCESSED_KEYS_FIELD = "processed_idempotency_keys"
IN_FLIGHT_KEYS_FIELD = "in_flight_idempotency_keys"


class IdempotencyStateError(RuntimeError):
    """Raised when saved idempotency state is malformed or requires recovery."""


class IdempotencyTracker:
    """Prevents duplicate execution of already-committed or in-flight batch keys."""

    def __init__(self, metadata_manager: MetadataManager) -> None:
        self._metadata = metadata_manager

    def _load_key_list(self, field_name: str) -> list[str]:
        data = self._metadata.load_metadata()
        raw_keys = data.get(field_name, [])
        if not isinstance(raw_keys, list) or not all(isinstance(k, str) for k in raw_keys):
            raise IdempotencyStateError(
                f"Malformed metadata field '{field_name}': expected list[str]"
            )
        return list(raw_keys)

    def _load_keys(self) -> list[str]:
        return self._load_key_list(PROCESSED_KEYS_FIELD)

    def _load_in_flight_keys(self) -> list[str]:
        return self._load_key_list(IN_FLIGHT_KEYS_FIELD)

    def _save_keys(self, field_name: str, keys: list[str]) -> None:
        self._metadata.set(field_name, keys)
        self._metadata.save_metadata()

    def has_processed(self, key: str) -> bool:
        """Return True if ``key`` has already been committed."""
        return key in self._load_keys()

    def is_in_flight(self, key: str) -> bool:
        """Return True if ``key`` started executing without a final commit."""
        return key in self._load_in_flight_keys()

    def mark_in_flight(self, key: str) -> None:
        """Persist ``key`` as in-flight before executing the operation."""
        in_flight = self._load_in_flight_keys()
        if key not in in_flight:
            in_flight.append(key)
            self._save_keys(IN_FLIGHT_KEYS_FIELD, in_flight)

    def clear_in_flight(self, key: str) -> None:
        """Remove ``key`` from in-flight tracking after rollback or failure."""
        in_flight = self._load_in_flight_keys()
        if key in in_flight:
            in_flight.remove(key)
            self._save_keys(IN_FLIGHT_KEYS_FIELD, in_flight)

    def mark_processed(self, key: str) -> None:
        """Record ``key`` as committed, clear in-flight state, and persist atomically."""
        keys = self._load_keys()
        in_flight = self._load_in_flight_keys()
        if key not in keys:
            keys.append(key)
        if key in in_flight:
            in_flight.remove(key)

        self._metadata.set(PROCESSED_KEYS_FIELD, keys)
        self._metadata.set(IN_FLIGHT_KEYS_FIELD, in_flight)
        self._metadata.save_metadata()

    def run_once[T](self, key: str, operation: Callable[[], T]) -> tuple[bool, T | None]:
        """Run ``operation`` only if ``key`` is neither committed nor in-flight.

        Safe commit/checkpoint ordering:
        1. Skip if ``key`` is already in ``processed_idempotency_keys``.
        2. Fail clearly if ``key`` is stuck in ``in_flight_idempotency_keys``.
        3. Persist ``key`` as in-flight before running ``operation()``.
        4. If ``operation()`` raises before finishing, clear in-flight and re-raise.
        5. After ``operation()`` succeeds, atomically mark committed and clear in-flight.
        """
        if self.has_processed(key):
            return False, None
        if self.is_in_flight(key):
            raise IdempotencyStateError(
                f"Idempotency key '{key}' is already in-flight; "
                "reconcile previous run before retrying."
            )

        self.mark_in_flight(key)
        try:
            result = operation()
        except Exception:
            self.clear_in_flight(key)
            raise

        self.mark_processed(key)
        return True, result
