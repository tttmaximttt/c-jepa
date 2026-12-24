"""Metrics on effect predictions. ``y`` arrays are (n, len(TARGETS)) deltas."""

from __future__ import annotations

from collections.abc import Sequence

import numpy as np

from cjepa.data.features import P95, invert_targets
from cjepa.schema.experiment import ExperimentRecord


def mae(y_true: np.ndarray, y_pred: np.ndarray) -> np.ndarray:
    return np.abs(y_true - y_pred).mean(axis=0)


def p95_mae_ms(records: Sequence[ExperimentRecord], y_true: np.ndarray, y_pred: np.ndarray) -> float:
    """MAE of the predicted absolute p95 latency at the entrypoint, in milliseconds."""
    t = np.array([invert_targets(r, y)[P95] for r, y in zip(records, y_true)])
    p = np.array([invert_targets(r, y)[P95] for r, y in zip(records, y_pred)])
    return float(np.abs(t - p).mean())


def noise_floor(y_controls: np.ndarray) -> np.ndarray:
    """Per-target std of the measured 'effect' in no-change control runs."""
    if len(y_controls) < 2:
        return np.zeros(y_controls.shape[1] if y_controls.ndim == 2 else 0)
    return y_controls.std(axis=0, ddof=1)


def direction_accuracy(y_true: np.ndarray, y_pred: np.ndarray, deadband: float, target: int = P95) -> float:
    """Share of runs where the predicted direction (up / down / no change within
    ``deadband``) matches the measured one. Use 2x the control noise floor as deadband."""

    def sign(v):
        return np.where(np.abs(v) <= deadband, 0, np.sign(v))

    return float((sign(y_true[:, target]) == sign(y_pred[:, target])).mean())


def slo_f1(records, y_true, y_pred, slo_ms: float) -> float:
    """F1 for predicting that the post-change entrypoint p95 breaches ``slo_ms``."""
    t = np.array([invert_targets(r, y)[P95] > slo_ms for r, y in zip(records, y_true)])
    p = np.array([invert_targets(r, y)[P95] > slo_ms for r, y in zip(records, y_pred)])
    tp, fp, fn = (t & p).sum(), (~t & p).sum(), (t & ~p).sum()
    return float(2 * tp / max(2 * tp + fp + fn, 1))


def group_bootstrap_ci(
    errors: np.ndarray, groups: Sequence[str], n_boot: int = 1000, alpha: float = 0.05, seed: int = 0
) -> tuple[float, float]:
    """CI of the mean error, resampling whole experiment groups (not single runs)."""
    rng = np.random.default_rng(seed)
    by_group: dict[str, list[float]] = {}
    for e, g in zip(errors, groups):
        by_group.setdefault(g, []).append(float(e))
    keys = list(by_group)
    means = []
    for _ in range(n_boot):
        pick = rng.choice(len(keys), size=len(keys), replace=True)
        vals = [v for k in pick for v in by_group[keys[k]]]
        means.append(np.mean(vals))
    return float(np.quantile(means, alpha / 2)), float(np.quantile(means, 1 - alpha / 2))


def evaluate(records: Sequence[ExperimentRecord], y_true, y_pred, deadband: float, slo_ms: float = 200.0) -> dict:
    groups = [r.group_id for r in records]
    abs_err = np.abs(y_true[:, P95] - y_pred[:, P95])
    lo, hi = group_bootstrap_ci(abs_err, groups)
    m = mae(y_true, y_pred)
    return {
        "n": len(records),
        "mae_d_log_p95": float(m[P95]),
        "mae_d_log_p95_ci": (lo, hi),
        "mae_p95_ms": p95_mae_ms(records, y_true, y_pred),
        "direction_acc": direction_accuracy(y_true, y_pred, deadband),
        "slo_f1": slo_f1(records, y_true, y_pred, slo_ms),
        "mae_all": [float(x) for x in m],
    }
