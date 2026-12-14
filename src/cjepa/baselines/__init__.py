"""Baselines. Every model implements ``Predictor`` and predicts effects (see features.TARGETS)."""

from cjepa.baselines.base import Predictor
from cjepa.baselines.no_change import NoChangeBaseline

__all__ = ["NoChangeBaseline", "Predictor", "make_model"]


def make_model(name: str, seed: int = 0, **kwargs) -> Predictor:
    """Factory used by the evaluation protocol and the CLI."""
    if name == "no_change":
        return NoChangeBaseline()
    if name == "xgboost":
        from cjepa.baselines.tabular import XGBoostBaseline

        return XGBoostBaseline(seed=seed, **kwargs)
    if name == "mlp":
        from cjepa.baselines.tabular import MLPBaseline

        return MLPBaseline(seed=seed, **kwargs)
    if name.startswith("gnn") or name == "code_jepa":
        from cjepa.baselines.gnn import ABLATION_VARIANTS, GraphPredictor

        return GraphPredictor(ABLATION_VARIANTS[name], seed=seed, **kwargs)
    raise KeyError(f"unknown model {name!r}")
