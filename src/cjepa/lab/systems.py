"""Load lab systems and turn (baseline + interventions) into a compose env file.

Every intervenable knob of component ``orders`` with key ``DB_POOL_SIZE`` is the compose
variable ``ORDERS_DB_POOL_SIZE``. Resources map to ``<COMPONENT>_CPUS``, ``_MEM_MB`` and
``_REPLICAS``. The compose files use ``${VAR:?}`` so a missing knob fails loudly.
"""

from __future__ import annotations

import os
from collections.abc import Iterable
from pathlib import Path

import yaml

from cjepa.schema.interventions import (
    ConfigurationChange,
    Intervention,
    NoChange,
    ResourceChange,
)
from cjepa.schema.system import SystemSpec

LAB_DIR = Path(os.environ.get("CJEPA_LAB_DIR", Path(__file__).resolve().parents[3] / "lab"))
SYSTEM_IDS = ("shop", "events", "catalog")
RESOURCE_PARAMS = {"cpus": "CPUS", "mem_mb": "MEM_MB", "replicas": "REPLICAS"}


def system_dir(system_id: str) -> Path:
    return LAB_DIR / "systems" / system_id


def compose_file(system_id: str) -> Path:
    return system_dir(system_id) / "compose.yml"


def load_system(system_id: str) -> SystemSpec:
    path = system_dir(system_id) / "system.yaml"
    spec = SystemSpec.model_validate(yaml.safe_load(path.read_text()))
    spec.validate_edges()
    return spec


def compose_var(component: str, key: str) -> str:
    return f"{component.upper().replace('-', '_')}_{key.upper()}"


def baseline_env(spec: SystemSpec) -> dict[str, str]:
    env: dict[str, str] = {}
    for c in spec.components:
        for k, v in c.config.items():
            env[compose_var(c.name, k)] = str(v)
        if c.cpus is not None:
            env[compose_var(c.name, "CPUS")] = _fmt(c.cpus)
        if c.mem_mb is not None:
            env[compose_var(c.name, "MEM_MB")] = str(c.mem_mb)
        env[compose_var(c.name, "REPLICAS")] = str(c.replicas)
    return env


def _fmt(v) -> str:
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, float) and v.is_integer():
        return f"{v:.1f}"
    return str(v)


def intervention_var(spec: SystemSpec, iv: Intervention) -> str | None:
    """Compose variable an intervention changes, or None for a control."""
    if isinstance(iv, NoChange):
        return None
    comp = spec.component(iv.target.component)  # raises if unknown
    if isinstance(iv, ResourceChange):
        if iv.parameter not in RESOURCE_PARAMS:
            raise ValueError(f"resource parameter must be one of {sorted(RESOURCE_PARAMS)}")
        return compose_var(comp.name, RESOURCE_PARAMS[iv.parameter])
    if isinstance(iv, ConfigurationChange):
        if iv.parameter not in comp.config:
            raise ValueError(
                f"{spec.system_id}.{comp.name} has no intervenable knob {iv.parameter!r}; "
                f"known: {sorted(comp.config)}"
            )
        return compose_var(comp.name, iv.parameter)
    raise NotImplementedError(f"the lab cannot apply {iv.type!r} interventions yet")


def apply_interventions(
    spec: SystemSpec, env: dict[str, str], interventions: Iterable[Intervention]
) -> tuple[dict[str, str], set[str]]:
    """Return (new env, components to recreate)."""
    new = dict(env)
    touched: set[str] = set()
    for iv in interventions:
        if isinstance(iv, NoChange):
            if iv.target.component != "*":
                touched.add(iv.target.component)
            continue
        var = intervention_var(spec, iv)
        assert var is not None
        new[var] = _fmt(iv.after)
        touched.add(iv.target.component)
    return new, touched


def render_env(env: dict[str, str]) -> str:
    return "".join(f"{k}={v}\n" for k, v in sorted(env.items()))
