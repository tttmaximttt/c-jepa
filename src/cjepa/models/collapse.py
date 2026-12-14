"""Representation-collapse monitoring (framework-agnostic, numpy).

Log these for encoder embeddings every epoch, for every variant. Collapse shows up as
per-dimension std going to zero and effective rank dropping towards 1.
"""

from __future__ import annotations

import numpy as np


def per_dim_std(z: np.ndarray) -> np.ndarray:
    """z: (batch, dim). Std of each embedding dimension across the batch."""
    return z.std(axis=0)


def effective_rank(z: np.ndarray, eps: float = 1e-12) -> float:
    """exp(entropy of the normalized singular value spectrum) (Roy & Vetterli, 2007).
    Ranges from 1 (fully collapsed) to min(batch, dim)."""
    zc = z - z.mean(axis=0, keepdims=True)
    s = np.linalg.svd(zc, compute_uv=False)
    p = s / max(s.sum(), eps)
    p = p[p > eps]
    return float(np.exp(-(p * np.log(p)).sum()))


def collapse_report(z: np.ndarray) -> dict[str, float]:
    std = per_dim_std(z)
    return {
        "std_mean": float(std.mean()),
        "std_min": float(std.min()),
        "frac_dead_dims": float((std < 1e-4).mean()),
        "effective_rank": effective_rank(z),
        "effective_rank_frac": effective_rank(z) / min(z.shape),
    }
