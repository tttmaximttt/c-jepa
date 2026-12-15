# Running the lab

Target machine: Windows + WSL2 (Ubuntu), Docker Engine installed *inside* WSL (cAdvisor
works there; Docker Desktop's cgroup layout may break container CPU/memory metrics).
Run one system at a time: co-located systems would add host noise.

## Setup

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[lab,ml,dev]"
pytest
```

## Bring a system up by hand

```bash
cd lab/systems/shop
docker compose --env-file baseline.env up -d --build --wait
curl 'localhost:8080/work?op=read&key=42'
open http://localhost:9090        # Prometheus
docker compose --env-file baseline.env down -v
```

`baseline.env` is generated from `system.yaml` (`cjepa lab env shop > baseline.env`); a
test fails if they drift apart. Every intervenable knob is a compose variable named
`<COMPONENT>_<KEY>` (for example `ORDERS_DB_POOL_SIZE`, `POSTGRES_CPUS`).

## Run a sweep

```bash
cjepa sweep plan sweeps/poc-v1.yaml --show 20      # counts and estimated hours
cjepa sweep run sweeps/poc-v1.yaml --out runs/poc-v1 --dry-run --limit 2
cjepa sweep run sweeps/poc-v1.yaml --out runs/poc-v1 --limit 10   # pilot
cjepa sweep run sweeps/poc-v1.yaml --out runs/poc-v1               # resumable
```

Phase 1 gate: a pilot of about 200 runs where control runs show a stable noise floor.

## The building block

`lab/service` is one Go binary used for every application component. Its behaviour is set
by env vars: CPU work per request, concurrency limit, downstream URLs, Postgres pool
and rows scanned, Redis read-through cache and TTL, Kafka producer batching, worker
concurrency, and latency/error injection. It exports Prometheus metrics on `/metrics`.

## Adding a knob

1. Read the env var in `lab/service/main.go` (or a datastore's command line).
2. Wire it as `${COMPONENT_KEY:?}` in the system's `compose.yml`.
3. Add it with its baseline value under the component's `config` in `system.yaml`.
4. Regenerate `baseline.env`, then add values to a sweep spec.
