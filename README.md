# C-JEPA (Code-JEPA)

Predicting the effect of changes on microservice systems with an action-conditioned
Joint Embedding Predictive Architecture.

The long-term target is any change to a running system: code, configuration, resources,
dependencies, infrastructure. The proof of concept starts with **configuration and
resource interventions** in a controlled home lab, because they can be applied as
randomized experiments and give clean causal labels.

## Research question

> Does action-conditioned latent predictive learning improve intervention-effect
> prediction, or reduce the calibration runs needed, on a previously unseen software
> system, compared with an equivalently pretrained supervised model?

The headline experiment is leave-one-system-out transfer: pretrain on two lab systems,
then measure error on the third after 0, 5, 10, 25, 50, 100 and 250 calibration runs.
Success criteria are pre-registered in
[`experiments/preregistration.yaml`](experiments/preregistration.yaml).

## Layout

```
lab/                       docker-compose home lab
  service/                 one configurable Go service used for every app component
  common/                  PostgreSQL, Prometheus, cAdvisor, k6 (shared by all systems)
  systems/{shop,events,catalog}/   system.yaml (topology + knobs), compose.yml, baseline.env
  load/workload.js         k6 workload families
sweeps/poc-v1.yaml         intervention space and protocol for the POC sweep
experiments/               pre-registered evaluation plan
src/cjepa/
  schema/                  Intervention, SystemSpec, SystemState, ExperimentRecord, Parquet I/O
  lab/                     system loading, intervention -> compose env mapping
  runner/                  sweep planning (controls, repeats, randomized order) and execution
  data/                    leakage-safe splits, system-agnostic features, synthetic data
  baselines/               no-change, XGBoost, MLP; GNN and Code-JEPA variants (stubs)
  eval/                    metrics, leave-one-system-out transfer protocol
  models/                  collapse monitoring (embedding std, effective rank)
docs/                      protocol, data schema, lab guide
tests/
```

## The three systems

| System | Architecture | Dominant behaviour |
|---|---|---|
| A `shop` | API -> Order service -> PostgreSQL | database contention |
| B `events` | API -> Kafka -> Workers -> PostgreSQL | queuing and backpressure |
| C `catalog` | API -> Redis -> Catalog service -> PostgreSQL | caching and read amplification |

They share building blocks (the same service binary, the same PostgreSQL) composed
differently, so a model can only transfer if it learned component behaviour.

## Quick start

```bash
pip install -e ".[lab,ml,dev]"
pytest

cjepa sweep plan sweeps/poc-v1.yaml                       # 378 runs, about 44 h
cjepa synth sweeps/poc-v1.yaml --out data/synthetic/poc-v1.parquet
cjepa eval transfer --data data/synthetic/poc-v1.parquet --seeds 1 --budgets 0 10 50
```

The synthetic generator is a toy queueing model for exercising the pipeline before
real data exists. Never report results on it. To run the real lab, see
[docs/lab.md](docs/lab.md).

## Phases

| Phase | Work | Gate |
|---|---|---|
| 0 | research question, metrics, splits, pre-registration | written down (this PR) |
| 1 | lab and runner, pilot sweep | ~200 runs, control noise floor measured |
| 2 | baselines: no-change, XGBoost, MLP, supervised GNN (from scratch and pretrained) | baseline table |
| 3 | Code-JEPA and the 4-way ablation (GNN, +reg, +JEPA, both) | honest win, tie or loss |
| 4 | calibration curves on all three rotations, compositional split, write-up | |

Out of scope for the POC: LLM integration, MCP, GitHub PR analysis, automated
source-code understanding, Kubernetes, vector databases, dashboards.

## Docs

* [Experimental protocol](docs/protocol.md)
* [Data schema](docs/data-schema.md)
* [Running the lab](docs/lab.md)

## Name

C-JEPA here means Code-JEPA. Unrelated to C-JEPA (contrastive, NeurIPS 2024) and
Causal-JEPA; cite carefully.
