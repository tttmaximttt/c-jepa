"""Interventions: the "action" input of the world model.

Every change to a system (a config value, a resource limit, a new edge, a dependency
bump, a code diff, an infrastructure change) is an ``Intervention``. The POC only
generates ``ConfigurationChange`` and ``ResourceChange`` in the lab, but the schema is
shared so that later change types slot in without a data migration.

All subtypes share the same base fields (target, operation, parameter, before, after,
scope, timestamp). Subtype-specific detail lives in extra fields on the subclass.
"""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Annotated, Literal, Union

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter

Scalar = Union[int, float, str, bool, None]


class Operation(str, Enum):
    update = "update"
    add = "add"
    remove = "remove"
    replace = "replace"
    restart = "restart"


class Scope(str, Enum):
    component = "component"  # one service/datastore
    edge = "edge"  # one dependency between two components
    system = "system"  # everything (e.g. a shared base image)


class Target(BaseModel):
    model_config = ConfigDict(extra="forbid")

    component: str = Field(description="Component name as in the system topology, or '*' for all.")
    resource: str | None = Field(
        default=None,
        description="Sub-resource inside the component, e.g. 'database_pool', 'http_server', 'cache'.",
    )


class _InterventionBase(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str | None = Field(default=None, description="Stable id, unique within a run.")
    target: Target
    operation: Operation = Operation.update
    parameter: str | None = None
    before: Scalar = None
    after: Scalar = None
    scope: Scope = Scope.component
    timestamp: datetime | None = None

    @property
    def key(self) -> str:
        """Identifies *what* was changed (not to which value): used for compositional splits."""
        res = f".{self.target.resource}" if self.target.resource else ""
        par = f".{self.parameter}" if self.parameter else ""
        return f"{self.type}:{self.target.component}{res}{par}"  # type: ignore[attr-defined]

    def numeric_before_after(self) -> tuple[float | None, float | None]:
        return _to_float(self.before), _to_float(self.after)


def _to_float(v: Scalar) -> float | None:
    if isinstance(v, bool) or v is None:
        return float(v) if isinstance(v, bool) else None
    if isinstance(v, (int, float)):
        return float(v)
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


class NoChange(_InterventionBase):
    """Control run: the runner goes through the same motions (including the restart, if
    ``operation == restart``) but changes nothing. Measures the noise floor."""

    type: Literal["none"] = "none"
    target: Target = Target(component="*")
    scope: Scope = Scope.system


class ConfigurationChange(_InterventionBase):
    """An application-level setting: pool sizes, concurrency, TTLs, timeouts, batch sizes."""

    type: Literal["configuration"] = "configuration"


class ResourceChange(_InterventionBase):
    """Compute resources: CPU limit, memory limit, replica count."""

    type: Literal["resource"] = "resource"


class TopologyChange(_InterventionBase):
    """Adds/removes a component or an edge between components."""

    type: Literal["topology"] = "topology"
    scope: Scope = Scope.edge
    edge_src: str | None = None
    edge_dst: str | None = None
    edge_kind: str | None = None


class DependencyChange(_InterventionBase):
    """A library, datastore or runtime version change (parameter = package name)."""

    type: Literal["dependency"] = "dependency"
    ecosystem: str | None = Field(default=None, description="e.g. 'go', 'npm', 'docker-image'")


class CodeChange(_InterventionBase):
    """A source code change. Keep the raw diff next to any structured representation.

    The POC does not generate these; the fields exist so code changes can be added
    without changing the row format.
    """

    type: Literal["code"] = "code"
    repo: str | None = None
    base_ref: str | None = None
    head_ref: str | None = None
    diff: str | None = Field(default=None, description="Raw unified diff (or None if diff_uri is set).")
    diff_uri: str | None = Field(default=None, description="Where the raw diff is stored if too big.")
    files_changed: list[str] = Field(default_factory=list)
    lines_added: int | None = None
    lines_deleted: int | None = None
    structured: dict[str, Scalar] = Field(
        default_factory=dict,
        description="Derived features (e.g. 'adds_db_query': True). Never replaces the raw diff.",
    )


class InfrastructureChange(_InterventionBase):
    """Host, network, base image, orchestrator or datastore deployment changes."""

    type: Literal["infrastructure"] = "infrastructure"


Intervention = Annotated[
    NoChange | ConfigurationChange | ResourceChange | TopologyChange | DependencyChange | CodeChange | InfrastructureChange,
    Field(discriminator="type"),
]

INTERVENTION_TYPES = (
    "none",
    "configuration",
    "resource",
    "topology",
    "dependency",
    "code",
    "infrastructure",
)

_adapter: TypeAdapter[Intervention] = TypeAdapter(Intervention)


def parse_intervention(data: dict | str) -> Intervention:
    """Parse from a dict or a JSON string, dispatching on ``type``."""
    if isinstance(data, str):
        return _adapter.validate_json(data)
    return _adapter.validate_python(data)
