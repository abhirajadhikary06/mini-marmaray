"""Durable, partition-level atomic checkpoint and metadata storage."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol


class StateVersionConflictError(RuntimeError):
    """Raised when an atomic compare-and-swap (CAS) write detects a stale version."""


@dataclass(frozen=True)
class VersionedState:
    """Envelope holding a JSON-serializable state payload and its monotonic version."""

    payload: dict[str, Any]
    version: int


class AtomicStateStoreProtocol(Protocol):
    """Minimal durable key-value store supporting atomic compare-and-swap writes."""

    def read(self, key: str) -> VersionedState | None: ...

    def compare_and_swap(
        self,
        key: str,
        payload: dict[str, Any],
        expected_version: int,
    ) -> VersionedState: ...


class InMemoryAtomicStateStore:
    """In-memory CAS state store for fast unit tests."""

    def __init__(self) -> None:
        self._store: dict[str, VersionedState] = {}

    def read(self, key: str) -> VersionedState | None:
        state = self._store.get(key)
        if state is None:
            return None
        return VersionedState(payload=dict(state.payload), version=state.version)

    def compare_and_swap(
        self,
        key: str,
        payload: dict[str, Any],
        expected_version: int,
    ) -> VersionedState:
        current = self._store.get(key)
        current_version = 0 if current is None else current.version
        if current_version != expected_version:
            raise StateVersionConflictError(
                f"Version conflict for '{key}': "
                f"expected {expected_version}, found {current_version}"
            )
        new_state = VersionedState(payload=dict(payload), version=current_version + 1)
        self._store[key] = new_state
        return new_state


class LocalAtomicFileStateStore:
    """Durable file-backed CAS store using write-to-tmp + atomic ``os.replace``."""

    def __init__(self, base_dir: str | Path) -> None:
        self._base_dir = Path(base_dir)
        self._base_dir.mkdir(parents=True, exist_ok=True)

    def _path_for(self, key: str) -> Path:
        safe_key = key.replace("/", "__").replace(":", "_")
        return self._base_dir / f"{safe_key}.json"

    def read(self, key: str) -> VersionedState | None:
        path = self._path_for(key)
        if not path.exists():
            return None
        raw = json.loads(path.read_text(encoding="utf-8"))
        return VersionedState(payload=dict(raw["payload"]), version=int(raw["version"]))

    def compare_and_swap(
        self,
        key: str,
        payload: dict[str, Any],
        expected_version: int,
    ) -> VersionedState:
        current = self.read(key)
        current_version = 0 if current is None else current.version
        if current_version != expected_version:
            raise StateVersionConflictError(
                f"Version conflict for '{key}': "
                f"expected {expected_version}, found {current_version}"
            )
        new_state = VersionedState(payload=dict(payload), version=current_version + 1)
        target = self._path_for(key)
        tmp = target.with_suffix(".json.tmp")
        tmp.write_text(
            json.dumps({"version": new_state.version, "payload": new_state.payload}),
            encoding="utf-8",
        )
        os.replace(tmp, target)
        return new_state


@dataclass(frozen=True)
class PartitionCheckpoint:
    """Per-partition offset/watermark snapshot for a job or stream."""

    job_id: str
    offsets: dict[str, int | str] = field(default_factory=dict)
    version: int = 0


class PartitionCheckpointManager:
    """Manages durable, partition-level checkpoints with atomic CAS commits."""

    def __init__(self, store: AtomicStateStoreProtocol) -> None:
        self._store = store

    def load(self, job_id: str) -> PartitionCheckpoint:
        if not job_id.strip():
            raise ValueError("job_id must be non-empty")
        state = self._store.read(f"checkpoint:{job_id}")
        if state is None:
            return PartitionCheckpoint(job_id=job_id, offsets={}, version=0)
        return PartitionCheckpoint(
            job_id=job_id,
            offsets=dict(state.payload.get("offsets", {})),
            version=state.version,
        )

    def commit_partition(
        self,
        job_id: str,
        partition: str,
        offset: int | str,
        expected_version: int,
    ) -> PartitionCheckpoint:
        """Atomically update a single partition offset and return the new snapshot."""
        if not partition.strip():
            raise ValueError("partition must be non-empty")
        current = self.load(job_id)
        updated_offsets = dict(current.offsets)
        updated_offsets[partition] = offset
        new_state = self._store.compare_and_swap(
            key=f"checkpoint:{job_id}",
            payload={"offsets": updated_offsets},
            expected_version=expected_version,
        )
        return PartitionCheckpoint(
            job_id=job_id,
            offsets=dict(new_state.payload["offsets"]),
            version=new_state.version,
        )


class DistributedMetadataManager:
    """Stores versioned job/dataset metadata atomically across restarts."""

    def __init__(self, store: AtomicStateStoreProtocol) -> None:
        self._store = store

    def get(self, namespace: str) -> VersionedState:
        if not namespace.strip():
            raise ValueError("namespace must be non-empty")
        state = self._store.read(f"metadata:{namespace}")
        if state is None:
            return VersionedState(payload={}, version=0)
        return state

    def put(
        self,
        namespace: str,
        updates: dict[str, Any],
        expected_version: int,
    ) -> VersionedState:
        current = self.get(namespace)
        merged = dict(current.payload)
        merged.update(updates)
        return self._store.compare_and_swap(
            key=f"metadata:{namespace}",
            payload=merged,
            expected_version=expected_version,
        )
