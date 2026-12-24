import numpy as np
import pytest

from cjepa.baselines import make_model
from cjepa.data.features import TARGETS, graph_features, tabular_features
from cjepa.eval.transfer import ModelSpec, run_transfer
from cjepa.models.collapse import collapse_report
from tests.conftest import require_xgboost


def test_features_have_fixed_length_across_systems(tiny_records):
    lengths = {len(tabular_features(r)) for r in tiny_records}
    assert len(lengths) == 1


def test_graph_features_shapes(tiny_records):
    g = graph_features(tiny_records[0])
    n = len(tiny_records[0].system.components)
    assert g["x_state"].shape[0] == g["x_action"].shape[0] == n
    assert g["edge_index"].shape == (2, len(tiny_records[0].system.edges))


def test_no_change_predicts_zero(tiny_records):
    y = make_model("no_change").fit(tiny_records).predict(tiny_records)
    assert y.shape == (len(tiny_records), len(TARGETS)) and not y.any()


@pytest.mark.parametrize("name", ["xgboost", "mlp"])
def test_tabular_baselines_fit_predict(tiny_records, name):
    pytest.importorskip("sklearn")
    if name == "xgboost":
        require_xgboost()
    y = make_model(name, max_iter=50) if name == "mlp" else make_model(name, n_estimators=20)
    out = y.fit(tiny_records).predict(tiny_records[:5])
    assert out.shape == (5, len(TARGETS)) and np.isfinite(out).all()


@pytest.mark.parametrize("name", ["gnn", "gnn_reg", "gnn_jepa", "code_jepa"])
def test_ablation_variants_registered(name):
    with pytest.raises(NotImplementedError):
        make_model(name).fit([])


def test_transfer_protocol_runs(tiny_records):
    require_xgboost()
    specs = [ModelSpec("xgb/pooled", "pooled", lambda s: make_model("xgboost", seed=s, n_estimators=10)),
             ModelSpec("xgb/target", "target_only", lambda s: make_model("xgboost", seed=s, n_estimators=10))]
    rows = run_transfer(tiny_records, specs, held_out_systems=["shop"], budgets=(0, 5), seeds=(0,))
    seen = {(r["model"], r["budget"]) for r in rows}
    assert ("no_change", 0) in seen and ("xgb/pooled", 0) in seen
    assert ("xgb/target", 0) not in seen  # target-only cannot do zero-shot
    assert ("xgb/target", 5) in seen


def test_collapse_report_detects_collapse():
    rng = np.random.default_rng(0)
    healthy = collapse_report(rng.normal(size=(256, 32)))
    collapsed = collapse_report(np.outer(rng.normal(size=256), np.ones(32)))
    assert healthy["effective_rank"] > 20 and collapsed["effective_rank"] < 1.5
