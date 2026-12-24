from __future__ import annotations

import numpy as np

from cjepa.baselines.base import Predictor
from cjepa.data.features import TARGETS


class NoChangeBaseline(Predictor):
    """Predicts that the intervention has no effect (all deltas zero). The floor."""

    name = "no_change"

    def fit(self, records):
        return self

    def predict(self, records):
        return np.zeros((len(records), len(TARGETS)), dtype=np.float32)
