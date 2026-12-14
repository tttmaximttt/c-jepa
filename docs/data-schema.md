# Data schema (v1)

One Parquet row per run. Source of truth: `src/cjepa/schema/`.

## ExperimentRecord

| Field | Meaning |
|---|---|
| `run_id`, `group_id`, `sweep_id` | identity; repeats share `group_id` (the leakage unit) |
| `system` | `SystemSpec`: components (kind, building block, baseline config, resources) and edges |
| `workload` | family, rps, read ratio, payload size, key space |
| `interventions` | list of `Intervention`; empty or `NoChange` for controls |
| `protocol` | warmup, window, settle, step, reset |
| `repeat_idx`, `order_idx`, `seed` | protocol bookkeeping |
| `before`, `after` | `SystemState` for the two windows |
| `status` | `ok`, `unstable` or `failed` (only `ok` is used for training) |
| `started_at`, `finished_at`, `host`, `lab_git_sha`, `notes` | provenance |

## Intervention

Every change is an intervention with a shared base:

```yaml
type: configuration          # none | configuration | resource | topology | dependency | code | infrastructure
target:
  component: orders
  resource: database_pool    # optional sub-resource
operation: update            # update | add | remove | replace | restart
parameter: DB_POOL_SIZE
before: 10
after: 50
scope: component             # component | edge | system
timestamp: 2026-12-14T12:00:00Z
```

Subtypes add their own fields:

```
Intervention
├── NoChange               control run (optionally restarts a component)
├── ConfigurationChange    application settings (POC)
├── ResourceChange         cpus, mem_mb, replicas (POC)
├── TopologyChange         edge_src, edge_dst, edge_kind
├── DependencyChange       ecosystem; parameter = package
├── CodeChange             repo, base_ref, head_ref, raw diff or diff_uri, files_changed,
│                          lines_added/deleted, structured features (never replaces the diff)
└── InfrastructureChange
```

`Intervention.key` (for example `configuration:orders.database_pool.DB_POOL_SIZE`)
identifies *what* changed, regardless of the value. The compositional split uses it.

## SystemState

Per component: `summary` (window mean) and `series` (sampled every `step_s`) for the
canonical metrics: `rps`, `latency_p50_ms`, `latency_p95_ms`, `latency_p99_ms`,
`error_rate`, `cpu_cores`, `mem_mb`, `inflight`, `queue_depth`, `consumer_lag`,
`cache_hit_ratio`, `db_pool_wait_ms`. Components report the subset that applies.
Per HTTP edge: client-side rps and p95. `client`: k6's view of the entrypoint.

## Parquet layout

Flat scalar columns for filtering (`system_id`, `group_id`, `is_control`,
`intervention_keys`, `workload_family`, `status`, ...) plus a denormalized
`interventions` struct list, and exact JSON columns (`system_json`, `before_json`, ...)
that round-trip through pydantic. The runner writes one file per run under
`<out>/records/`; `read_records(dir)` reads them all. Bump `SCHEMA_VERSION` on any
breaking change.
