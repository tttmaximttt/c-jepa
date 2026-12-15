"""System topology: components (nodes) and dependencies (edges)."""

from __future__ import annotations

import hashlib
import json
from enum import Enum

from pydantic import BaseModel, ConfigDict, Field


class ComponentKind(str, Enum):
    api = "api"  # entrypoint HTTP service
    service = "service"  # internal HTTP service
    worker = "worker"  # queue consumer
    postgres = "postgres"
    redis = "redis"
    kafka = "kafka"


class EdgeKind(str, Enum):
    http = "http"
    sql = "sql"
    cache = "cache"
    produce = "produce"
    consume = "consume"


class Component(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str
    kind: ComponentKind
    # Shared building block this component is made from, e.g. "cjepa-service", "postgres:16".
    # Components built from the same block across systems are what transfer should exploit.
    block: str
    config: dict[str, str] = Field(default_factory=dict, description="Baseline config (env).")
    cpus: float | None = None
    mem_mb: int | None = None
    replicas: int = 1


class Edge(BaseModel):
    model_config = ConfigDict(extra="forbid")

    src: str
    dst: str
    kind: EdgeKind


class SystemSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    system_id: str
    description: str = ""
    dominant_behavior: str = ""
    entrypoint: str
    components: list[Component]
    edges: list[Edge]

    def component(self, name: str) -> Component:
        for c in self.components:
            if c.name == name:
                return c
        raise KeyError(f"{self.system_id}: no component {name!r}")

    @property
    def topology_hash(self) -> str:
        """Hash of structure only (names, kinds, edges), not of config values."""
        payload = {
            "components": sorted((c.name, c.kind.value, c.block) for c in self.components),
            "edges": sorted((e.src, e.dst, e.kind.value) for e in self.edges),
        }
        return hashlib.sha256(json.dumps(payload).encode()).hexdigest()[:16]

    def validate_edges(self) -> None:
        names = {c.name for c in self.components}
        for e in self.edges:
            if e.src not in names or e.dst not in names:
                raise ValueError(f"{self.system_id}: edge {e.src}->{e.dst} references unknown component")
        if self.entrypoint not in names:
            raise ValueError(f"{self.system_id}: unknown entrypoint {self.entrypoint}")
