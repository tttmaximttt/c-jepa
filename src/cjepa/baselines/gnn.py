"""Graph models: the supervised GNN baseline and the Code-JEPA variants (stubs).

All four ablation variants share one backbone so the only difference is the loss:

    L_total = L_supervised + lambda_jepa * L_jepa + lambda_reg * L_reg

    | variant         | supervised | JEPA | regularizer |
    |-----------------|:----------:|:----:|:-----------:|
    | gnn             |     x      |      |             |
    | gnn_reg         |     x      |      |      x      |
    | gnn_jepa        |     x      |  x   |             |
    | code_jepa       |     x      |  x   |      x      |

Backbone (planned):
    graph encoder   GATv2 over components, node input = kind + before metrics
    action encoder  MLP over per-node intervention features (features.graph_features)
    predictor       (z_before, action, workload) -> z_after_hat
    target encoder  EMA copy of the graph encoder applied to the *after* state (JEPA only)
    heads           MLP from z_after_hat at the entrypoint -> effect targets
    regularizer     VICReg variance/covariance or SIGReg on encoder embeddings

"From scratch" vs "pretrained" is a training regime, not a variant: the transfer
protocol trains a fresh model on calibration runs only, or pretrains on the source
systems and then fine-tunes with ``adapt``. Keep backbone, inputs, splits and tuning
budget identical across variants, and monitor embedding variance and effective rank
(models.collapse) every epoch.

Implemented in Phase 3; this module fixes the interface and the configs now so the
evaluation protocol can be written and tested against it.
"""

from __future__ import annotations

from dataclasses import dataclass

from cjepa.baselines.base import Predictor


@dataclass(frozen=True)
class GraphModelConfig:
    name: str
    lambda_jepa: float = 0.0
    lambda_reg: float = 0.0
    regularizer: str = "vicreg"  # "vicreg" | "sigreg"
    hidden: int = 128
    layers: int = 3
    heads: int = 4
    ema_decay: float = 0.996
    lr: float = 3e-4
    epochs: int = 200
    finetune_epochs: int = 50
    batch_size: int = 64


ABLATION_VARIANTS: dict[str, GraphModelConfig] = {
    "gnn": GraphModelConfig("gnn"),
    "gnn_reg": GraphModelConfig("gnn_reg", lambda_reg=1.0),
    "gnn_jepa": GraphModelConfig("gnn_jepa", lambda_jepa=1.0),
    "code_jepa": GraphModelConfig("code_jepa", lambda_jepa=1.0, lambda_reg=1.0),
}


class GraphPredictor(Predictor):
    zero_shot = True
    supports_finetune = True

    def __init__(self, config: GraphModelConfig, seed: int = 0, device: str = "cuda"):
        self.config = config
        self.name = config.name
        self.seed = seed
        self.device = device

    def fit(self, records):
        raise NotImplementedError(
            "Graph models land in Phase 3, after the Phase 2 baseline table exists. "
            "Inputs: features.graph_features(record)."
        )

    def adapt(self, source, calib):
        raise NotImplementedError("Fine-tuning on calibration runs lands with fit().")

    def predict(self, records):
        raise NotImplementedError
