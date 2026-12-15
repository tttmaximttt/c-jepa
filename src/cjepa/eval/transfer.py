"""Leave-one-system-out transfer with calibration budgets: the main experiment.

For every held-out system H in {shop, events, catalog}, budget k in DEFAULT_BUDGETS
and seed s:

    regime            trained on                      who
    ----------------  ------------------------------  ---------------------------------
    target_only       k calibration runs of H         XGBoost, MLP, GNN from scratch
    pooled            other systems + k runs of H     XGBoost, MLP (tabular transfer)
    pretrain_adapt    pretrain on others, adapt on k  GNN, GNN+reg, GNN+JEPA, Code-JEPA

At k = 0 only zero-shot regimes (pooled, pretrain_adapt) are evaluated; target_only
needs at least ``min_target_runs``. The no-change baseline is reported at every k.
The test set of H is fixed across budgets so curves are comparable.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass

import numpy as np

from cjepa.baselines.base import Predictor
from cjepa.data.features import targets
from cjepa.data.splits import DEFAULT_BUDGETS, calibration_splits, usable
from cjepa.eval.metrics import evaluate, noise_floor
from cjepa.schema.experiment import ExperimentRecord

log = logging.getLogger(__name__)

REGIMES = ("target_only", "pooled", "pretrain_adapt")
# A rotation needs at least this many usable groups in the held-out system
# (some for the fixed test set, the rest for the calibration pool).
MIN_HELD_OUT_GROUPS = 2


def check_coverage(records: Sequence[ExperimentRecord], held_out_systems: Sequence[str]) -> dict[str, str]:
    """Rotations that cannot be evaluated, as {held_out_system: reason}. Partial sweeps
    are normal; they skip rotations instead of aborting the whole evaluation."""
    ok = [records[i] for i in usable(records)]
    groups: dict[str, set[str]] = {}
    for r in ok:
        groups.setdefault(r.system_id, set()).add(r.group_id)
    problems = {}
    for held in held_out_systems:
        n_held = len(groups.get(held, ()))
        n_src = sum(len(g) for sid, g in groups.items() if sid != held)
        if n_held < MIN_HELD_OUT_GROUPS:
            problems[held] = f"{n_held} usable experiment groups in {held} (need {MIN_HELD_OUT_GROUPS})"
        elif n_src == 0:
            problems[held] = "no usable runs in the source systems"
    return problems


@dataclass(frozen=True)
class ModelSpec:
    name: str
    regime: str
    factory: Callable[[int], Predictor]  # seed -> fresh model


def run_transfer(
    records: Sequence[ExperimentRecord],
    models: Sequence[ModelSpec],
    held_out_systems: Sequence[str] = ("shop", "events", "catalog"),
    budgets: Sequence[int] = DEFAULT_BUDGETS,
    seeds: Sequence[int] = (0, 1, 2, 3, 4),
    min_target_runs: int = 5,
    slo_ms: float = 200.0,
) -> list[dict]:
    from cjepa.baselines.no_change import NoChangeBaseline

    rows: list[dict] = []
    skipped = check_coverage(records, held_out_systems)
    for held, reason in skipped.items():
        log.warning("skipping rotation held_out=%s: %s", held, reason)
    for held in held_out_systems:
        if held in skipped:
            continue
        for seed in seeds:
            for split in calibration_splits(records, held, budgets, seed=seed):
                src = [records[i] for i in split.train]
                cal = [records[i] for i in split.calib]
                test = [records[i] for i in split.test]
                y_true = np.stack([targets(r) for r in test])
                ctrl = [r for r in src + cal if r.is_control]
                deadband = 2 * float(noise_floor(np.stack([targets(r) for r in ctrl]))[0]) if len(ctrl) > 1 else 0.0
                k = split.meta["budget"]
                candidates = [ModelSpec("no_change", "none", lambda s: NoChangeBaseline())] + list(models)
                for ms in candidates:
                    if ms.regime == "target_only" and k < min_target_runs:
                        continue
                    model = ms.factory(seed)
                    if ms.regime == "target_only":
                        model.fit(cal)
                    elif ms.regime == "pooled":
                        model.fit(src + cal)
                    elif ms.regime == "pretrain_adapt":
                        model.fit(src)
                        if cal:
                            model.adapt(src, cal)
                    else:
                        model.fit([])
                    y_pred = model.predict(test)
                    res = evaluate(test, y_true, y_pred, deadband, slo_ms)
                    rows.append({"held_out": held, "budget": k, "seed": seed, "model": ms.name,
                                 "regime": ms.regime, "deadband": deadband, **res})
    return rows


def runs_to_reach(rows: list[dict], model: str, held_out: str, target_mae: float,
                  metric: str = "mae_d_log_p95") -> int | None:
    """Smallest budget at which ``model`` (mean over seeds) reaches ``target_mae``.
    Used for the 'fewer calibration runs' success criterion."""
    by_k: dict[int, list[float]] = {}
    for r in rows:
        if r["model"] == model and r["held_out"] == held_out:
            by_k.setdefault(r["budget"], []).append(r[metric])
    for k in sorted(by_k):
        if np.mean(by_k[k]) <= target_mae:
            return k
    return None
