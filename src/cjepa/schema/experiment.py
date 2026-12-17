"""One experiment = one row: state before, intervention(s), workload, state after."""

from __future__ import annotations

from datetime import datetime
from enum import Enum

from pydantic import BaseModel, ConfigDict, Field

from cjepa.schema.interventions import Intervention, NoChange
from cjepa.schema.observations import SystemState
from cjepa.schema.system import SystemSpec

SCHEMA_VERSION = 1


class WorkloadFamily(str, Enum):
    steady = "steady"
    ramp = "ramp"
    spike = "spike"
    read_heavy = "read_heavy"
    write_heavy = "write_heavy"


class Workload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    family: WorkloadFamily = WorkloadFamily.steady
    rps: float
    read_ratio: float = Field(default=0.8, ge=0.0, le=1.0)
    payload_bytes: int = 512
    key_space: int = Field(default=10_000, description="Distinct keys; drives cache hit ratio.")


class Protocol(BaseModel):
    """Timing of one run. Load runs continuously; the intervention lands mid-run:

    reset -> warmup_s -> [before window_s] -> intervene -> settle_s -> [after window_s]
    """

    model_config = ConfigDict(extra="forbid")

    warmup_s: float = 60
    window_s: float = 120
    settle_s: float = 60
    step_s: float = 5
    reset: bool = Field(default=True, description="Recreate containers and volumes before the run.")


class RunStatus(str, Enum):
    ok = "ok"
    failed = "failed"  # runner error; row kept for bookkeeping, excluded from training
    unstable = "unstable"  # before-window never reached steady state
    incomplete = "incomplete"  # required telemetry or load coverage missing in a window


class ExperimentRecord(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: int = SCHEMA_VERSION
    run_id: str
    # Repeats of the same planned (system, workload, interventions) share a group_id.
    # Splits must never separate a group: that is the leakage unit.
    group_id: str
    sweep_id: str
    system: SystemSpec
    workload: Workload
    interventions: list[Intervention] = Field(default_factory=list)
    protocol: Protocol = Field(default_factory=Protocol)
    repeat_idx: int = 0
    order_idx: int = Field(default=0, description="Position in the (randomized) execution order.")
    seed: int = 0
    before: SystemState | None = None
    after: SystemState | None = None
    status: RunStatus = RunStatus.ok
    started_at: datetime | None = None
    finished_at: datetime | None = None
    host: str | None = None
    lab_git_sha: str | None = None
    notes: str = ""

    @property
    def system_id(self) -> str:
        return self.system.system_id

    @property
    def is_control(self) -> bool:
        return not self.interventions or all(isinstance(i, NoChange) for i in self.interventions)

    @property
    def intervention_keys(self) -> list[str]:
        return sorted(i.key for i in self.interventions if not isinstance(i, NoChange))
