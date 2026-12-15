from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Sequence

import numpy as np

from cjepa.schema.experiment import ExperimentRecord


class Predictor(ABC):
    """Predicts effect targets (features.TARGETS) for experiment records.

    Training regimes used by the transfer protocol:
      * ``fit(source)``                       pretrain on source systems
      * ``adapt(calib)``                      adapt to the target system with k runs
      * ``fit(calib)`` on a fresh model       train from scratch on the target only
    """

    name: str = "predictor"
    #: Can it predict for a system it has never seen (budget 0)?
    zero_shot: bool = True
    #: Does ``adapt`` do something other than refit on pooled data?
    supports_finetune: bool = False

    @abstractmethod
    def fit(self, records: Sequence[ExperimentRecord]) -> Predictor: ...

    @abstractmethod
    def predict(self, records: Sequence[ExperimentRecord]) -> np.ndarray: ...

    def adapt(
        self, source: Sequence[ExperimentRecord], calib: Sequence[ExperimentRecord]
    ) -> Predictor:
        """Default adaptation: refit on source + calibration runs (pooled)."""
        return self.fit(list(source) + list(calib))
