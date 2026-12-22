"""WorkUnitCalculator interface mirroring Uber Marmaray's IWorkUnitCalculator."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any

from mini_marmaray.common.sources.work_unit import WorkUnit


class IWorkUnitCalculator(ABC):
    """Calculates discrete ``WorkUnit`` slices to be read from a source."""

    @abstractmethod
    def init_previous_run_state(self, previous_metadata: dict[str, Any] | None = None) -> None:
        """Initialize calculator state from previous execution metadata/checkpoints."""

    @abstractmethod
    def compute_work_units(self) -> list[WorkUnit]:
        """Compute and return the list of ``WorkUnit`` items for the current run."""
