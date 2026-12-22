"""Unit tests for WorkUnit and IWorkUnitCalculator."""

from typing import Any

import pytest

from mini_marmaray.common.sources.work_unit import WorkUnit
from mini_marmaray.common.sources.work_unit_calculator import IWorkUnitCalculator


def test_work_unit_creation_and_properties() -> None:
    wu = WorkUnit(id="kafka-orders-p0", properties={"start_offset": 10, "end_offset": 50})

    assert wu.id == "kafka-orders-p0"
    assert wu.get_property("start_offset") == 10
    assert wu.get_property("missing", -1) == -1


def test_work_unit_validation() -> None:
    with pytest.raises(ValueError, match="non-empty string"):
        WorkUnit(id="")

    with pytest.raises(TypeError, match="must be a dict"):
        WorkUnit(id="wu-1", properties=["bad"])  # type: ignore[arg-type]


def test_work_unit_calculator_contract() -> None:
    class DummyCalculator(IWorkUnitCalculator):
        def __init__(self) -> None:
            self.last_offset = 0

        def init_previous_run_state(self, previous_metadata: dict[str, Any] | None = None) -> None:
            if previous_metadata and "last_offset" in previous_metadata:
                self.last_offset = int(previous_metadata["last_offset"])

        def compute_work_units(self) -> list[WorkUnit]:
            return [
                WorkUnit(
                    id="partition-0",
                    properties={
                        "start_offset": self.last_offset,
                        "end_offset": self.last_offset + 100,
                    },
                )
            ]

    calc = DummyCalculator()
    calc.init_previous_run_state({"last_offset": 200})
    units = calc.compute_work_units()

    assert len(units) == 1
    assert units[0].get_property("start_offset") == 200
    assert units[0].get_property("end_offset") == 300
