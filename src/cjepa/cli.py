"""Command line entry point: ``cjepa <command>``.

    cjepa lab env shop                       print the baseline compose env for a system
    cjepa sweep plan sweeps/poc-v1.yaml      show run counts and estimated hours
    cjepa sweep run sweeps/poc-v1.yaml --out runs/poc-v1 [--dry-run] [--limit N]
    cjepa synth sweeps/poc-v1.yaml --out data/synthetic/poc-v1.parquet
    cjepa eval transfer --data runs/poc-v1/records --models xgboost:pooled mlp:pooled
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path


def _lab_env(a) -> None:
    from cjepa.lab import baseline_env, load_system, render_env

    sys.stdout.write(render_env(baseline_env(load_system(a.system))))


def _plan(a) -> None:
    from cjepa.runner.sweep import SweepSpec, plan_sweep, summarize_plan

    spec = SweepSpec.from_yaml(a.spec)
    runs = plan_sweep(spec)
    print(json.dumps(summarize_plan(runs, spec.protocol), indent=2))
    if a.show:
        for r in runs[: a.show]:
            ivs = ", ".join(f"{i.key}: {i.before}->{i.after}" for i in r.interventions)
            print(f"{r.order_idx:4d} {r.system_id:8s} {r.workload.family.value:12s} rps={r.workload.rps:<6} {ivs}")


def _run(a) -> None:
    from cjepa.runner.execute import Executor
    from cjepa.runner.sweep import SweepSpec, plan_sweep

    spec = SweepSpec.from_yaml(a.spec)
    runs = plan_sweep(spec)
    if a.system:
        runs = [r for r in runs if r.system_id == a.system]
    rerun = frozenset(a.rerun or ())
    if rerun:
        unknown = rerun - {r.run_id for r in runs}
        if unknown:
            raise SystemExit(f"--rerun: not in this plan: {', '.join(sorted(unknown))}")
        runs = [r for r in runs if r.run_id in rerun]
    if a.limit:
        runs = runs[: a.limit]
    ex = Executor(spec, Path(a.out), prom_url=a.prometheus, dry_run=a.dry_run)
    ex.run_all(runs, rerun=rerun)


def _synth(a) -> None:
    from cjepa.data.synthetic import synthetic_dataset
    from cjepa.runner.sweep import SweepSpec
    from cjepa.schema.parquet import write_records

    recs = synthetic_dataset(SweepSpec.from_yaml(a.spec), noise=a.noise)
    write_records(recs, a.out)
    print(f"wrote {len(recs)} synthetic records to {a.out}")


def _transfer(a) -> None:
    import pandas as pd

    from cjepa.baselines import make_model
    from cjepa.eval.transfer import ModelSpec, check_coverage, run_transfer
    from cjepa.schema.parquet import read_records

    recs = read_records(a.data)
    specs = []
    for m in a.models:
        name, regime = m.split(":")
        specs.append(ModelSpec(f"{name}/{regime}", regime, lambda s, n=name: make_model(n, seed=s)))
    for held, reason in check_coverage(recs, ["shop", "events", "catalog"]).items():
        print(f"SKIPPED rotation held_out={held}: {reason}")
    rows = run_transfer(recs, specs, budgets=a.budgets, seeds=range(a.seeds))
    if not rows:
        print("no rotation could be evaluated")
        return
    df = pd.DataFrame(rows)
    if a.out:
        Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(a.out, index=False)
    table = df.groupby(["held_out", "model", "budget"])["mae_d_log_p95"].mean().unstack("budget")
    print(table.round(3).to_string())


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser(prog="cjepa")
    sub = p.add_subparsers(required=True)

    lab = sub.add_parser("lab").add_subparsers(required=True)
    e = lab.add_parser("env", help="print baseline env file for a system")
    e.add_argument("system")
    e.set_defaults(fn=_lab_env)

    sw = sub.add_parser("sweep").add_subparsers(required=True)
    pl = sw.add_parser("plan")
    pl.add_argument("spec")
    pl.add_argument("--show", type=int, default=0, help="print the first N planned runs")
    pl.set_defaults(fn=_plan)
    rn = sw.add_parser("run")
    rn.add_argument("spec")
    rn.add_argument("--out", required=True)
    rn.add_argument("--system", help="only runs for this system")
    rn.add_argument("--limit", type=int)
    rn.add_argument("--prometheus", default=None,
                    help="Prometheus URL (default: http://127.0.0.1:$LAB_PROMETHEUS_PORT, port 9090)")
    rn.add_argument("--dry-run", action="store_true", help="print docker commands, do not run")
    rn.add_argument("--rerun", nargs="+", metavar="RUN_ID",
                    help="run only these runs, again; old records move to records/superseded/")
    rn.set_defaults(fn=_run)

    sy = sub.add_parser("synth", help="generate a synthetic dataset (pipeline testing only)")
    sy.add_argument("spec")
    sy.add_argument("--out", required=True)
    sy.add_argument("--noise", type=float, default=0.05)
    sy.set_defaults(fn=_synth)

    ev = sub.add_parser("eval").add_subparsers(required=True)
    tr = ev.add_parser("transfer", help="leave-one-system-out with calibration budgets")
    tr.add_argument("--data", required=True)
    tr.add_argument("--models", nargs="+", default=["xgboost:pooled", "xgboost:target_only", "mlp:pooled"],
                    help="name:regime, regime in target_only|pooled|pretrain_adapt")
    tr.add_argument("--budgets", type=int, nargs="+", default=[0, 5, 10, 25, 50, 100, 250])
    tr.add_argument("--seeds", type=int, default=5)
    tr.add_argument("--out")
    tr.set_defaults(fn=_transfer)

    a = p.parse_args(argv)
    a.fn(a)


if __name__ == "__main__":
    main()
