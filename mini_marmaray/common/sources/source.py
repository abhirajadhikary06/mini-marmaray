"""Source interface mirroring Uber Marmaray's ISource."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Iterable

from mini_marmaray.common.data.avro_payload import AvroPayload


class ISource(ABC):
    """Abstract base class for all data sources in mini-marmaray."""

    @abstractmethod
    def get_data(self) -> Iterable[AvroPayload]:
        """Read records from the source system and yield ``AvroPayload`` items."""
