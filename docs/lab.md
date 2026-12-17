# Running the lab

Target machine: Windows + WSL2 (Ubuntu), Docker Engine installed *inside* WSL (cAdvisor
works there; Docker Desktop's cgroup layout may break container CPU/memory metrics).
Run one system at a time: co-located systems would add host noise.

## Setup

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[lab,ml,dev]"
pytest                      # also runs the k6 RNG tests if node is installed
(cd lab/service && go test ./...)
# worker idempotency against a real Postgres (any scratch database works):
(cd lab/service && CJEPA_TEST_PG_DSN=postgres://postgres@localhost:5432/postgres go test ./...)
```

On macOS, XGBoost needs the OpenMP runtime (`brew install libomp`); without it the
XGBoost tests are skipped.

Ports 8080 (API) and 9090 (Prometheus) are bound to `127.0.0.1` only: the services are
unauthenticated and outside traffic would skew measurements. To reach them from another
machine, opt in with `LAB_BIND_ADDR=0.0.0.0` in the environment.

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

The runner keeps only one system up at a time: when the next run belongs to another
system it tears the previous project down first, and it tears down on exit and after a
failed run. If `docker compose down` keeps failing (3 attempts), the sweep stops with
instructions instead of starting another project on busy ports. On resume, runs recorded
as `failed` are retried; `ok`, `unstable` and `incomplete` runs are kept. Each run's Parquet file is written atomically, so a resumed sweep never
skips a run whose file was cut off by a crash.

Phase 1 gate: a pilot of about 200 runs where control runs show a stable noise floor.

## The building block

`lab/service` is one Go binary used for every application component. Its behaviour is set
by env vars: CPU work per request, concurrency limit, downstream URLs, Postgres pool
and rows scanned, Redis read-through cache and TTL, Kafka producer batching, worker
concurrency, and latency/error injection. Kafka workers retry a failed message with
backoff and commit only the contiguous prefix of finished offsets per partition, so a
failed database write is never skipped. At most `WORKER_MAX_OUTSTANDING` (1000) fetched
messages wait behind an unfinished one before fetching pauses, and failed commits are
retried with per-partition backoff (a failing partition does not slow the others,
and completions during its backoff are coalesced into the next attempt). Keys must be
32-bit integers: the API answers 400 otherwise. A message that can never succeed
(invalid key, Postgres data or constraint error) is written to the `dead_letters` table
and then committed past, so it cannot block its partition. Each event carries a producer-assigned id stored in the unique
`orders.event_id`, so retries and redeliveries never write twice. It exports Prometheus metrics on `/metrics`.

## Adding a knob

1. Read the env var in `lab/service/main.go` (or a datastore's command line).
2. Wire it as `${COMPONENT_KEY:?}` in the system's `compose.yml`.
3. Add it with its baseline value under the component's `config` in `system.yaml`.
4. Regenerate `baseline.env`, then add values to a sweep spec.
