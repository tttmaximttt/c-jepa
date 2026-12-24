"""Feature extraction shared by all baselines.

Features are *system-agnostic*: components are described by their kind (api, service,
worker, postgres, redis, kafka), never by their name, so a model trained on two systems
can be applied to the third. Targets are effects (after - before), not absolute values:
predicting "no change" is the baseline every model must beat.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from functools import lru_cache

import numpy as np

from cjepa.lab.systems import RESOURCE_PARAMS, SYSTEM_IDS, load_system
from cjepa.schema import observations as M
from cjepa.schema.experiment import ExperimentRecord, WorkloadFamily
from cjepa.schema.interventions import INTERVENTION_TYPES, NoChange
from cjepa.schema.system import ComponentKind, EdgeKind

KINDS = [k.value for k in ComponentKind]
EDGE_KINDS = [k.value for k in EdgeKind]
NODE_METRICS = list(M.ALL_METRICS)
FAMILIES = [f.value for f in WorkloadFamily]

# Prediction targets: (metric at the system entrypoint, transform).
# "log" targets are predicted as log1p(after) - log1p(before), i.e. relative change.
TARGETS: list[tuple[str, str]] = [
    (M.LATENCY_P95_MS, "log"),
    (M.LATENCY_P50_MS, "log"),
    (M.ERROR_RATE, "lin"),
    (M.RPS, "log"),
]
TARGET_NAMES = [f"d_{m}" for m, _ in TARGETS]
P95 = 0  # index of the headline target


@lru_cache(maxsize=1)
def param_vocab() -> tuple[str, ...]:
    """Every intervenable parameter in the lab (config knobs + resources)."""
    keys = set(RESOURCE_PARAMS)
    for sid in SYSTEM_IDS:
        for c in load_system(sid).components:
            keys.update(c.config)
    return tuple(sorted(keys))


def _num(x) -> float | None:
    if isinstance(x, bool):
        return float(x)
    if isinstance(x, (int, float)):
        return float(x)
    if isinstance(x, str):
        if x.lower() in ("true", "on"):
            return 1.0
        if x.lower() in ("false", "off"):
            return 0.0
        try:
            return float(x)
        except ValueError:
            return None
    return None


def _log_ratio(before, after) -> float:
    b, a = _num(before), _num(after)
    if b is None or a is None:
        return 0.0
    return math.log1p(max(a, 0)) - math.log1p(max(b, 0))


class MissingObservation(ValueError):
    """A label needs a metric that was not observed. Never impute it: a missing
    after-window scrape would otherwise look like a latency improvement."""


def missing_required(rec: ExperimentRecord) -> list[str]:
    """Target metrics absent at the entrypoint, as 'before:<metric>' / 'after:<metric>'."""
    out = []
    for side, state in (("before", rec.before), ("after", rec.after)):
        for m, _ in TARGETS:
            if state is None or not state.has(rec.system.entrypoint, m):
                out.append(f"{side}:{m}")
    return out


def _entry_value(state, rec: ExperimentRecord, metric: str) -> float:
    v = state.get(rec.system.entrypoint, metric)
    if math.isnan(v):
        raise MissingObservation(f"{rec.run_id}: {metric} not observed at {rec.system.entrypoint}")
    return v


def targets(rec: ExperimentRecord) -> np.ndarray:
    """Effect labels. Raises MissingObservation instead of imputing missing telemetry;
    ``splits.usable`` already drops such records."""
    out = []
    for m, tr in TARGETS:
        b, a = _entry_value(rec.before, rec, m), _entry_value(rec.after, rec, m)
        out.append(math.log1p(a) - math.log1p(b) if tr == "log" else a - b)
    return np.asarray(out, dtype=np.float32)


def invert_targets(rec: ExperimentRecord, y: np.ndarray) -> np.ndarray:
    """Predicted deltas -> predicted absolute 'after' values at the entrypoint."""
    out = []
    for j, (m, tr) in enumerate(TARGETS):
        b = _entry_value(rec.before, rec, m)
        out.append(math.expm1(math.log1p(b) + y[j]) if tr == "log" else b + y[j])
    return np.asarray(out)


def tabular_features(rec: ExperimentRecord) -> np.ndarray:
    """Fixed-length vector: workload, per-kind before-state aggregates, interventions."""
    f: list[float] = []
    wl = rec.workload
    f += [math.log1p(wl.rps), wl.read_ratio, math.log1p(wl.key_space), math.log1p(wl.payload_bytes)]
    f += [1.0 if wl.family.value == fam else 0.0 for fam in FAMILIES]

    by_kind: dict[str, list] = {k: [] for k in KINDS}
    for c in rec.system.components:
        by_kind[c.kind.value].append(c.name)
    for k in KINDS:
        names = by_kind[k]
        f.append(float(len(names)))
        for m in NODE_METRICS:
            vals = [rec.before.get(n, m) for n in names]
            vals = [v for v in vals if not math.isnan(v)]
            # value + observed mask, so "absent" is distinguishable from a measured 0
            f += [math.log1p(max(np.mean(vals), 0)), 1.0] if vals else [0.0, 0.0]
    for m, _ in TARGETS:
        f.append(math.log1p(max(_entry_value(rec.before, rec, m), 0)))

    # Interventions: summed over all changes in the run.
    vocab = param_vocab()
    iv_type = np.zeros(len(INTERVENTION_TYPES))
    iv_kind = np.zeros(len(KINDS))
    iv_param = np.zeros(len(vocab))
    for iv in rec.interventions:
        iv_type[INTERVENTION_TYPES.index(iv.type)] += 1
        if isinstance(iv, NoChange):
            continue
        kind = rec.system.component(iv.target.component).kind.value
        iv_kind[KINDS.index(kind)] += 1
        if iv.parameter in vocab:
            iv_param[vocab.index(iv.parameter)] += _log_ratio(iv.before, iv.after) or 1e-3
    f += list(iv_type) + list(iv_kind) + list(iv_param)
    f.append(float(len(rec.intervention_keys)))
    return np.asarray(f, dtype=np.float32)


def build_matrix(records: Sequence[ExperimentRecord], idx: Sequence[int]):
    if not len(idx):
        return np.zeros((0, len(tabular_features(records[0])))), np.zeros((0, len(TARGETS)))
    X = np.stack([tabular_features(records[i]) for i in idx])
    Y = np.stack([targets(records[i]) for i in idx])
    return X, Y


def graph_features(rec: ExperimentRecord) -> dict[str, np.ndarray]:
    """Graph view for GNN / Code-JEPA: node features (kind + before metrics + per-node
    intervention), edge index and edge kinds, plus global workload features."""
    vocab = param_vocab()
    names = [c.name for c in rec.system.components]
    x_state, x_action = [], []
    for c in rec.system.components:
        kind = [1.0 if c.kind.value == k else 0.0 for k in KINDS]
        mets = []
        for m in NODE_METRICS:
            v = rec.before.get(c.name, m)
            mets += [0.0, 0.0] if math.isnan(v) else [math.log1p(max(v, 0)), 1.0]  # value, mask
        x_state.append(kind + mets)
        act = np.zeros(len(vocab) + len(INTERVENTION_TYPES))
        for iv in rec.interventions:
            if isinstance(iv, NoChange) or iv.target.component != c.name:
                continue
            act[len(vocab) + INTERVENTION_TYPES.index(iv.type)] = 1.0
            if iv.parameter in vocab:
                act[vocab.index(iv.parameter)] = _log_ratio(iv.before, iv.after) or 1e-3
        x_action.append(act)
    src = [names.index(e.src) for e in rec.system.edges]
    dst = [names.index(e.dst) for e in rec.system.edges]
    wl = rec.workload
    return {
        "x_state": np.asarray(x_state, dtype=np.float32),
        "x_action": np.asarray(x_action, dtype=np.float32),
        "edge_index": np.asarray([src, dst], dtype=np.int64),
        "edge_kind": np.asarray([EDGE_KINDS.index(e.kind.value) for e in rec.system.edges], dtype=np.int64),
        "workload": np.asarray([math.log1p(wl.rps), wl.read_ratio, math.log1p(wl.key_space)], dtype=np.float32),
        "entry": np.asarray(names.index(rec.system.entrypoint)),
        "y": targets(rec),
    }
