"""Regression tests for the PR 1 review findings."""

import gzip
import shutil
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path

import numpy as np
import pytest

from cjepa.data.features import MissingObservation, targets
from cjepa.data.splits import usable
from cjepa.eval.transfer import ModelSpec, check_coverage, run_transfer
from cjepa.runner.collect import k6_coverage_ok
from cjepa.runner.execute import Executor
from cjepa.runner.sweep import plan_sweep
from cjepa.schema import RunStatus
from cjepa.schema.parquet import read_records, write_records
from tests.conftest import posix_cmds

# --- High: port conflicts across systems -------------------------------------------


def test_switching_systems_tears_down_previous_project(tiny_spec, tmp_path):
    runs = plan_sweep(tiny_spec)
    pick = {}
    for r in runs:
        pick.setdefault(r.system_id, r)
    seq = [pick["shop"], pick["events"], pick["shop"]]
    for i, r in enumerate(seq):  # distinct run ids, same lifecycle
        seq[i] = r.model_copy(update={"run_id": f"{r.run_id}_{i}"})
    ex = Executor(tiny_spec, tmp_path, dry_run=True)
    ex.run_all(seq)
    cmds = posix_cmds(ex.commands)

    def idx(pred, start=0):
        return next(i for i in range(start, len(cmds)) if pred(cmds[i]))

    up_events = idx(lambda c: "systems/events/compose.yml" in c and " up -d --wait" in c)
    shop_down = [i for i, c in enumerate(cmds) if "systems/shop/compose.yml" in c and " down -v" in c]
    assert any(i < up_events for i in shop_down), "shop still holds ports when events starts"
    up_shop_again = idx(lambda c: "systems/shop/compose.yml" in c and " up -d --wait" in c, up_events)
    events_down = [i for i, c in enumerate(cmds) if "systems/events/compose.yml" in c and " down -v" in c]
    assert any(up_events < i < up_shop_again for i in events_down)
    assert "systems/shop/compose.yml" in cmds[-1] and " down -v" in cmds[-1], "not torn down on exit"
    assert ex._active is None


def test_failure_tears_down_and_keeps_going(tiny_spec, tmp_path, monkeypatch):
    from cjepa.runner import execute

    r = next(x for x in plan_sweep(tiny_spec) if x.system_id == "shop")
    ex = Executor(tiny_spec, tmp_path, dry_run=False)
    calls = []

    def fake_exec(cmd, commands, dry_run, background=False, check=True):
        commands.append(" ".join(cmd))
        calls.append(" ".join(cmd))
        if " up -d --wait" in " ".join(cmd):
            raise RuntimeError("port is already allocated")

    monkeypatch.setattr(execute, "_exec", fake_exec)
    rec = ex.run_one(r)
    assert rec.status == RunStatus.failed and "port" in rec.notes
    assert ex._active is None and " down -v" in calls[-1]


# --- High: missing telemetry must survive Parquet ----------------------------------


def test_nonfinite_metrics_round_trip(tiny_records, tmp_path):
    rec = tiny_records[0].model_copy(deep=True)
    comp = rec.before.components[0]
    comp.summary["rps"] = float("nan")
    comp.series["rps"] = [1.0, float("nan"), float("inf")]
    rec = rec.model_validate(rec.model_dump())  # re-validate after mutation
    from cjepa.schema.observations import EdgeState

    rec.after.edges.append(EdgeState(src="api", dst="x", summary={"rps": float("nan")}))
    rec = rec.model_validate(rec.model_dump())
    write_records([rec], tmp_path / "r.parquet")
    back = read_records(tmp_path / "r.parquet")[0]
    assert back == rec
    assert np.isnan(back.before.get(comp.component, "rps"))
    assert back.before.components[0].series["rps"] == [1.0, None, None]
    assert back.after.edges[-1].summary["rps"] is None


# --- High: missing after-window scrape must not become a label ---------------------


def test_missing_post_change_scrape_is_not_a_label(tiny_records):
    rec = next(r for r in tiny_records if r.system_id == "shop").model_copy(deep=True)
    rec.after.components = [c for c in rec.after.components if c.component != rec.system.entrypoint]
    with pytest.raises(MissingObservation):
        targets(rec)
    assert usable([rec]) == []


def test_zero_errors_differ_from_absent_errors(tiny_records):
    rec = next(r for r in tiny_records if r.system_id == "shop").model_copy(deep=True)
    entry = next(c for c in rec.after.components if c.component == rec.system.entrypoint)
    entry.summary["error_rate"] = 0.0
    assert usable([rec]) == [0]
    entry.summary["error_rate"] = None
    assert usable([rec]) == []


# --- Medium: load must cover both windows -------------------------------------------


def _k6_csv(path: Path, times: list[float]) -> None:
    lines = ["metric_name,timestamp,metric_value"]
    for t in times:
        lines += [f"http_reqs,{t},1", f"http_req_duration,{t},5.0", f"http_req_failed,{t},0"]
    with gzip.open(path, "wt") as f:
        f.write("\n".join(lines) + "\n")


def test_k6_coverage_detects_load_ending_early(tmp_path):
    t0 = datetime(2026, 1, 1, tzinfo=UTC)
    t1 = t0 + timedelta(seconds=120)
    full, early = tmp_path / "full.csv.gz", tmp_path / "early.csv.gz"
    base = t0.timestamp()
    _k6_csv(full, [base + i * 0.5 for i in range(240)])
    _k6_csv(early, [base + i * 0.5 for i in range(200)])  # stops 20 s before t1
    assert k6_coverage_ok(full, t0, t1, max_gap_s=5)
    assert not k6_coverage_ok(early, t0, t1, max_gap_s=5)
    assert not k6_coverage_ok(tmp_path / "missing.csv.gz", t0, t1)


def test_load_is_stopped_only_after_the_after_window(tiny_spec, tmp_path):
    r = next(x for x in plan_sweep(tiny_spec) if len(x.interventions) > 1 and not x.is_control)
    ex = Executor(tiny_spec, tmp_path, dry_run=True)
    ex.run_one(r)
    cmds = posix_cmds(ex.commands)
    k6_start = next(i for i, c in enumerate(cmds) if " k6 run " in c)
    recreates = [i for i, c in enumerate(cmds) if "--force-recreate" in c]
    stop = next(i for i, c in enumerate(cmds) if c.startswith("docker kill --signal SIGINT cjepa-k6-"))
    assert len(recreates) >= 2 and k6_start < min(recreates) and stop > max(recreates)
    dur = int(cmds[k6_start].split("DURATION_S=")[1].split()[0])
    p = tiny_spec.protocol
    assert dur > p.warmup_s + 2 * p.window_s + p.settle_s + 600  # no fixed small allowance


# --- Medium: partial datasets must not crash evaluation -----------------------------


def test_transfer_skips_system_with_no_usable_runs(tiny_records):
    recs = [r.model_copy(update={"status": RunStatus.failed}) if r.system_id == "catalog" else r
            for r in tiny_records]
    assert "catalog" in check_coverage(recs, ["shop", "events", "catalog"])
    from cjepa.baselines import make_model

    rows = run_transfer(recs, [ModelSpec("nc", "pooled", lambda s: make_model("no_change"))],
                        budgets=(0,), seeds=(0,))
    held = {r["held_out"] for r in rows}
    assert held == {"shop", "events"}


# --- Medium: interrupted writes ------------------------------------------------------


def test_interrupted_write_leaves_no_parquet_and_resume_reruns(tiny_spec, tiny_records, tmp_path, monkeypatch):
    import pyarrow.parquet as pq

    from cjepa.schema import parquet as pqmod

    out = tmp_path / "records"
    write_records(tiny_records[:1], out / f"{tiny_records[0].run_id}.parquet")

    def crash(table, where, *a, **k):
        Path(where).write_bytes(b"PAR1-truncated")
        raise KeyboardInterrupt

    monkeypatch.setattr(pqmod.pq, "write_table", crash)
    with pytest.raises(KeyboardInterrupt):
        write_records(tiny_records[1:2], out / f"{tiny_records[1].run_id}.parquet")
    monkeypatch.setattr(pqmod.pq, "write_table", pq.write_table)

    assert not (out / f"{tiny_records[1].run_id}.parquet").exists()
    assert len(read_records(out)) == 1
    ex = Executor(tiny_spec, tmp_path)
    assert ex.done_run_ids() == {tiny_records[0].run_id}


# --- Medium: k6 randomness per request (JS) ------------------------------------------


@pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")
def test_k6_js_node_tests():
    load = Path(__file__).parents[1] / "lab" / "load"
    res = subprocess.run(["node", "--test", "rng.test.mjs", "scenario.test.mjs"], cwd=load, capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stdout + res.stderr
