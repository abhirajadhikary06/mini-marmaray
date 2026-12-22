"""Sink interface mirroring Uber Marmaray's ISink."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Iterable

from mini_marmaray.common.data.avro_payload import AvroPayload


class ISink(ABC):
    """Abstract base class for all data sinks in mini-marmaray."""

    @abstractmethod
    def write(self, data: Iterable[AvroPayload]) -> None:
        """Write processed ``AvroPayload`` records to the destination system."""
