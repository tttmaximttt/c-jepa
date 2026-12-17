# Experimental protocol

The protocol is what makes the results defensible, so it is fixed before data generation.
The evaluation plan itself is pre-registered in [`experiments/preregistration.yaml`](../experiments/preregistration.yaml).

## One run

Load runs continuously for the whole run; the intervention lands in the middle.

```
reset (compose down -v; up --wait)
  -> warmup_s              (60 s)  k6 starts here and runs until the end
  -> BEFORE window         (120 s)
  -> apply intervention    recreate only the touched components
  -> settle_s              (60 s)
  -> AFTER window          (120 s)
  -> stop k6 (load stays on through the end of the after window, however long recreation took)
  -> collect Prometheus (per component, per edge) + k6 CSV (client view) -> Parquet row
```

About 7 to 8 minutes per run including reset, so roughly 180 runs per day on one machine.
A run whose before-window entrypoint RPS has a coefficient of variation above 0.15 is
marked `unstable` and excluded from training (kept in the data for bookkeeping).

Ratios such as error rate and cache hit ratio are computed from separate numerator and
denominator series: a missing numerator (no error has happened yet, so the counter for
that label does not exist) counts as 0 when traffic was observed, and the ratio is
missing only when the traffic itself was not observed. Ramp and spike stages are laid
out over the nominal run length; the k6 safety margin is only a final hold.

A run is marked `incomplete` when k6 traffic has a gap longer than one step in either
window, or when a target metric is missing at the entrypoint in either window. Missing
metrics are stored as null, never as 0, and records without every target observation
are dropped before any split (`splits.usable`), so lost telemetry cannot turn into a
"latency improved" label.

## Controls, repeats and ordering

* **Experiment group.** One planned (system, workload, interventions) combination. Every
  group runs `repeats` times (default 3). Repeats share a `group_id`, which is the unit
  for splitting and for bootstrap confidence intervals.
* **No-change controls.** About 15% of groups are controls: the runner recreates a
  component with an *identical* config. This measures the noise floor including the
  restart itself, and sets the deadband for direction-of-change accuracy.
* **Randomized order.** All runs of a sweep are shuffled with a fixed seed, so slow
  drift (thermal, background load, disk fill) is not confounded with any intervention.
* **State reset.** Every run starts from fresh containers and volumes.
* **No baseline values.** Interventions that set a knob to its current value are
  skipped; those are controls and are planned as such.
* **Composite interventions.** A share of groups change two knobs at once, which feeds
  the compositional split.

## Systems

Three structurally different systems that share building blocks (`cjepa-service`,
`postgres:16`), so transfer of component behaviour can be tested:

| System | Architecture | Dominant behaviour |
|---|---|---|
| A `shop` | API -> Order service -> PostgreSQL | database contention |
| B `events` | API -> Kafka -> Workers -> PostgreSQL | queuing and backpressure |
| C `catalog` | API -> Redis -> Catalog service -> PostgreSQL | caching and read amplification |

## Splits

Never split telemetry windows of one run, and never split an experiment group. See
`cjepa.data.splits`:

| Split | Train | Test | Purpose |
|---|---|---|---|
| `leave_one_system_out` | 2 systems | the 3rd | zero-shot transfer |
| `calibration_splits` | 2 systems + k runs of the 3rd | fixed 40% of the 3rd's groups | sample-efficiency curve |
| `compositional_split` | single interventions + controls | unseen combinations | compositional generalization |
| `workload_split` | other workload families | held-out family | workload shift |
| `value_range_split` | other values | extreme knob values | extrapolation |
| `group_split` | random groups | random groups | sanity only |

Budget k = 250 needs at least about 420 usable runs of the held-out system (60% of its
groups form the calibration pool). The POC sweep (`sweeps/poc-v1.yaml`, 126 runs per
system) supports budgets up to 50; grow `groups_per_workload` once the pipeline is proven.

## Models and regimes

| Regime | Trained on | Models |
|---|---|---|
| `target_only` | k calibration runs only | XGBoost, MLP, GNN from scratch |
| `pooled` | source systems + k runs | XGBoost, MLP |
| `pretrain_adapt` | pretrain on sources, fine-tune on k | GNN, GNN+reg, GNN+JEPA, Code-JEPA |

The no-change baseline is reported at every budget. At k = 0 only models that can predict
zero-shot are compared.

## Targets

Models predict the **effect** at the entrypoint, `delta = after - before` (in log space for
latency and throughput). A model can look accurate on absolute values just by predicting
that nothing changes; the no-change baseline makes that visible.

## Out of scope for the POC

LLM integration, MCP, GitHub PR analysis, automated source-code understanding,
Kubernetes, vector databases, production dashboards. The `CodeChange` schema exists so
code changes can be added later without changing the data format.
