"""Tabular baselines on system-agnostic features (features.tabular_features)."""

from __future__ import annotations

import numpy as np

from cjepa.baselines.base import Predictor
from cjepa.data.features import TARGETS, tabular_features, targets


def _xy(records):
    X = np.stack([tabular_features(r) for r in records])
    Y = np.stack([targets(r) for r in records])
    return X, Y


class XGBoostBaseline(Predictor):
    """One gradient-boosted tree model per target."""

    name = "xgboost"

    def __init__(self, seed: int = 0, n_estimators: int = 300, max_depth: int = 5, learning_rate: float = 0.05):
        self.seed = seed
        self.params = dict(n_estimators=n_estimators, max_depth=max_depth, learning_rate=learning_rate)
        self.models: list = []

    def fit(self, records):
        from xgboost import XGBRegressor

        X, Y = _xy(records)
        self.models = []
        for j in range(Y.shape[1]):
            m = XGBRegressor(random_state=self.seed, n_jobs=0, **self.params)
            m.fit(X, Y[:, j])
            self.models.append(m)
        return self

    def predict(self, records):
        X = np.stack([tabular_features(r) for r in records])
        return np.stack([m.predict(X) for m in self.models], axis=1).astype(np.float32)


class MLPBaseline(Predictor):
    """Standardized features -> MLP (scikit-learn). The simplest neural baseline."""

    name = "mlp"

    def __init__(self, seed: int = 0, hidden: tuple[int, ...] = (128, 128), max_iter: int = 500):
        self.seed = seed
        self.hidden = hidden
        self.max_iter = max_iter
        self.model = None

    def fit(self, records):
        from sklearn.neural_network import MLPRegressor
        from sklearn.pipeline import make_pipeline
        from sklearn.preprocessing import StandardScaler

        X, Y = _xy(records)
        self.model = make_pipeline(
            StandardScaler(),
            MLPRegressor(hidden_layer_sizes=self.hidden, max_iter=self.max_iter,
                         random_state=self.seed, early_stopping=len(X) >= 50),
        )
        self.model.fit(X, Y)
        return self

    def predict(self, records):
        X = np.stack([tabular_features(r) for r in records])
        out = self.model.predict(X)
        return np.asarray(out, dtype=np.float32).reshape(len(records), len(TARGETS))
