"""Directed Acyclic Graph (DAG) representation for ordering pipeline jobs."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field


@dataclass
class JobNode:
    """Represents a single runnable job inside a ``JobDag``."""

    name: str
    action: Callable[[], None]
    dependencies: set[str] = field(default_factory=set)


class JobDag:
    """Stores job nodes and dependency edges with cycle detection."""

    def __init__(self) -> None:
        self._nodes: dict[str, JobNode] = {}

    def add_job(
        self,
        name: str,
        action: Callable[[], None],
        dependencies: list[str] | set[str] | None = None,
    ) -> None:
        """Register a job node and its upstream dependency names."""
        if name in self._nodes:
            raise ValueError(f"Job '{name}' already exists in the DAG")
        self._nodes[name] = JobNode(
            name=name,
            action=action,
            dependencies=set(dependencies or ()),
        )

    def get_job(self, name: str) -> JobNode:
        """Return a registered job node by name."""
        if name not in self._nodes:
            raise KeyError(f"Job '{name}' not found in the DAG")
        return self._nodes[name]

    def get_execution_order(self) -> list[JobNode]:
        """Return jobs in a valid topological execution order.

        Raises:
            ValueError: If any dependency is missing or the graph contains a cycle.
        """
        for node in self._nodes.values():
            missing = node.dependencies - self._nodes.keys()
            if missing:
                missing_list = ", ".join(sorted(missing))
                raise ValueError(f"Job '{node.name}' has missing dependencies: {missing_list}")

        in_degree: dict[str, int] = {
            name: len(node.dependencies) for name, node in self._nodes.items()
        }
        dependents: dict[str, list[str]] = {name: [] for name in self._nodes}
        for name, node in self._nodes.items():
            for dep in node.dependencies:
                dependents[dep].append(name)

        queue: deque[str] = deque(sorted(name for name, deg in in_degree.items() if deg == 0))
        ordered: list[JobNode] = []

        while queue:
            current = queue.popleft()
            ordered.append(self._nodes[current])
            for nxt in sorted(dependents[current]):
                in_degree[nxt] -= 1
                if in_degree[nxt] == 0:
                    queue.append(nxt)

        if len(ordered) != len(self._nodes):
            raise ValueError("Cycle detected in JobDag")

        return ordered
