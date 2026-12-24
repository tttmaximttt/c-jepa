"""Sweep specs and the experimental protocol.

A sweep spec defines an intervention space per system. ``plan_sweep`` turns it into a
list of runs that follows the protocol:

* every planned (system, workload, interventions) combination is an *experiment group*
  and is repeated ``repeats`` times (repeats share a ``group_id``);
* no-change control groups are mixed in (``control_fraction``); a control recreates a
  component with an identical config, so restart effects are measured too;
* execution order is randomized with a fixed seed, so drift over the day is not
  confounded with any one intervention;
* values equal to the baseline are skipped (they would be unlabeled controls).
"""

from __future__ import annotations

import hashlib
import json
import random
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field

from cjepa.lab.systems import RESOURCE_PARAMS, load_system
from cjepa.schema.experiment import Protocol, Workload
from cjepa.schema.interventions import (
    ConfigurationChange,
    Intervention,
    NoChange,
    Operation,
    ResourceChange,
    Target,
)
from cjepa.schema.system import SystemSpec


class KnobSpec(BaseModel):
    """One dimension of the intervention space."""

    model_config = ConfigDict(extra="forbid")

    type: Literal["configuration", "resource"]
    component: str
    parameter: str
    values: list[int | float | str]
    resource: str | None = None


class SamplingSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mode: Literal["grid", "random"] = "random"
    # random mode: number of distinct non-control groups per (system, workload)
    groups_per_workload: int = 20
    # >1 creates composite interventions (several knobs changed at once)
    max_interventions: int = 1
    # probability that a sampled group is composite when max_interventions > 1
    composite_prob: float = 0.3


class SweepSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    sweep_id: str
    systems: list[str]
    seed: int = 0
    repeats: int = Field(default=3, ge=1)
    control_fraction: float = Field(default=0.15, ge=0.0, lt=1.0)
    randomize_order: bool = True
    protocol: Protocol = Field(default_factory=Protocol)
    workloads: list[Workload]
    # Keyed by system id; "*" applies to every system that has the named component.
    interventions: dict[str, list[KnobSpec]]
    sampling: SamplingSpec = Field(default_factory=SamplingSpec)

    @classmethod
    def from_yaml(cls, path: str | Path) -> SweepSpec:
        return cls.model_validate(yaml.safe_load(Path(path).read_text()))


class PlannedRun(BaseModel):
    model_config = ConfigDict(extra="forbid")

    run_id: str
    group_id: str
    sweep_id: str
    system_id: str
    workload: Workload
    interventions: list[Intervention]
    repeat_idx: int
    order_idx: int = 0
    seed: int

    @property
    def is_control(self) -> bool:
        return all(isinstance(i, NoChange) for i in self.interventions)


def _knobs_for(spec: SweepSpec, system: SystemSpec) -> list[KnobSpec]:
    names = {c.name for c in system.components}
    knobs = list(spec.interventions.get(system.system_id, []))
    knobs += [k for k in spec.interventions.get("*", []) if k.component in names]
    return knobs


def _baseline_value(system: SystemSpec, knob: KnobSpec) -> str:
    comp = system.component(knob.component)
    if knob.type == "resource":
        if knob.parameter not in RESOURCE_PARAMS:
            raise ValueError(f"unknown resource parameter {knob.parameter}")
        return str(getattr(comp, knob.parameter))
    if knob.parameter not in comp.config:
        raise ValueError(f"{system.system_id}.{comp.name}: unknown knob {knob.parameter}")
    return comp.config[knob.parameter]


def _same(a, b) -> bool:
    try:
        return float(a) == float(b)
    except (TypeError, ValueError):
        return str(a) == str(b)


def _make(system: SystemSpec, knob: KnobSpec, value) -> Intervention:
    before = _baseline_value(system, knob)
    cls = ConfigurationChange if knob.type == "configuration" else ResourceChange
    return cls(
        target=Target(component=knob.component, resource=knob.resource),
        operation=Operation.update,
        parameter=knob.parameter,
        before=_coerce(before),
        after=value,
    )


def _coerce(v: str):
    for f in (int, float):
        try:
            return f(v)
        except ValueError:
            pass
    return v


def _single_options(system: SystemSpec, knobs: list[KnobSpec]) -> list[tuple[KnobSpec, object]]:
    out = []
    for k in knobs:
        base = _baseline_value(system, k)
        out += [(k, v) for v in k.values if not _same(v, base)]
    return out


def _group_id(system_id: str, workload: Workload, ivs: list[Intervention]) -> str:
    payload = {
        "system": system_id,
        "workload": workload.model_dump(mode="json"),
        "interventions": sorted(
            json.dumps(i.model_dump(mode="json", exclude={"id", "timestamp"}), sort_keys=True)
            for i in ivs
        ),
    }
    return "g_" + hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:12]


def plan_sweep(spec: SweepSpec) -> list[PlannedRun]:
    rng = random.Random(spec.seed)
    groups: list[tuple[str, Workload, list[Intervention]]] = []

    for system_id in spec.systems:
        system = load_system(system_id)
        knobs = _knobs_for(spec, system)
        options = _single_options(system, knobs)
        if not options:
            raise ValueError(f"sweep {spec.sweep_id}: no interventions for system {system_id}")
        control_targets = sorted({k.component for k in knobs})

        for wl in spec.workloads:
            treated: list[list[Intervention]] = []
            if spec.sampling.mode == "grid":
                treated = [[_make(system, k, v)] for k, v in options]
            else:
                seen: set[str] = set()
                attempts = 0
                while len(treated) < spec.sampling.groups_per_workload and attempts < 1000:
                    attempts += 1
                    n = 1
                    if spec.sampling.max_interventions > 1 and rng.random() < spec.sampling.composite_prob:
                        n = rng.randint(2, spec.sampling.max_interventions)
                    picks = rng.sample(options, k=min(n, len(options)))
                    # at most one value per knob
                    if len({(k.component, k.parameter) for k, _ in picks}) < len(picks):
                        continue
                    ivs = [_make(system, k, v) for k, v in picks]
                    gid = _group_id(system_id, wl, ivs)
                    if gid in seen:
                        continue
                    seen.add(gid)
                    treated.append(ivs)

            n_controls = max(1, round(len(treated) * spec.control_fraction / (1 - spec.control_fraction)))
            controls = [
                [NoChange(target=Target(component=control_targets[i % len(control_targets)]),
                          operation=Operation.restart)]
                for i in range(n_controls)
            ]
            for ivs in treated + controls:
                groups.append((system_id, wl, ivs))

    runs: list[PlannedRun] = []
    for system_id, wl, ivs in groups:
        gid = _group_id(system_id, wl, ivs)
        for rep in range(spec.repeats):
            for j, iv in enumerate(ivs):
                iv.id = f"iv{j}"
            runs.append(
                PlannedRun(
                    run_id=f"{gid}_r{rep}",
                    group_id=gid,
                    sweep_id=spec.sweep_id,
                    system_id=system_id,
                    workload=wl,
                    interventions=[i.model_copy() for i in ivs],
                    repeat_idx=rep,
                    seed=rng.randrange(2**31),
                )
            )
    # Controls with the same target and workload share a group (they are the same planned
    # experiment, i.e. extra repeats); keep their run ids unique.
    uniq: dict[str, PlannedRun] = {}
    for r in runs:
        rid = r.run_id
        k = 1
        while rid in uniq:
            rid = f"{r.run_id}_{k}"
            k += 1
        uniq[rid] = r.model_copy(update={"run_id": rid})
    runs = list(uniq.values())

    if spec.randomize_order:
        rng.shuffle(runs)
    for i, r in enumerate(runs):
        r.order_idx = i
    return runs


def summarize_plan(runs: list[PlannedRun], protocol: Protocol) -> dict:
    per_run = protocol.warmup_s + 2 * protocol.window_s + protocol.settle_s + 60  # +reset
    by_system: dict[str, int] = {}
    for r in runs:
        by_system[r.system_id] = by_system.get(r.system_id, 0) + 1
    return {
        "runs": len(runs),
        "groups": len({r.group_id for r in runs}),
        "controls": sum(r.is_control for r in runs),
        "by_system": by_system,
        "est_hours": round(len(runs) * per_run / 3600, 1),
    }

