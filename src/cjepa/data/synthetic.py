"""A toy queueing simulator that produces ExperimentRecords without Docker.

It exists so the schema, splits, baselines and evaluation can be developed and tested
before the lab has produced real data. Its numbers mean nothing scientifically: do not
report results on it. It does keep the qualitative behaviours of the three systems
(pool contention, queue backlog, cache hit ratio) so that baselines have signal to find.
"""

from __future__ import annotations

import math
from datetime import UTC, datetime, timedelta

import numpy as np

from cjepa.lab.systems import apply_interventions, baseline_env, compose_var, load_system
from cjepa.runner.sweep import PlannedRun, SweepSpec, plan_sweep
from cjepa.schema import observations as M
from cjepa.schema.experiment import ExperimentRecord, Workload
from cjepa.schema.observations import ComponentState, SystemState
from cjepa.schema.system import ComponentKind, EdgeKind, SystemSpec

TIMEOUT_MS = 5000.0


def _f(env: dict[str, str], comp: str, key: str, default: float = 0.0) -> float:
    v = env.get(compose_var(comp, key))
    if v is None:
        return default
    if v in ("true", "on"):
        return 1.0
    if v in ("false", "off"):
        return 0.0
    try:
        return float(v)
    except ValueError:
        return default


def _queue(lam: float, mu: float, service_ms: float) -> tuple[float, float, float]:
    """(mean latency ms, p95 ms, error rate) for arrival rate lam and capacity mu."""
    rho = lam / max(mu, 1e-9)
    if rho >= 0.98:
        err = max(0.0, 1.0 - 0.98 / rho)
        return TIMEOUT_MS * 0.4, TIMEOUT_MS * 0.9, err
    mean = service_ms / (1.0 - rho)
    return mean, mean * (2.2 + 2.0 * rho), 0.0


def simulate_state(
    system: SystemSpec, wl: Workload, env: dict[str, str], rng: np.random.Generator,
    start: datetime, window_s: float = 120, step_s: float = 5, noise: float = 0.05,
) -> SystemState:
    lam = wl.rps
    reads, writes = lam * wl.read_ratio, lam * (1 - wl.read_ratio)
    out: dict[str, dict[str, float]] = {c.name: {} for c in system.components}
    pg = next((c.name for c in system.components if c.kind == ComponentKind.postgres), None)
    pg_cpus = _f(env, pg, "CPUS", 2.0) if pg else 2.0
    sync = _f(env, pg, "SYNCHRONOUS_COMMIT", 1.0) if pg else 1.0
    pg_maxconn = _f(env, pg, "MAX_CONNECTIONS", 100) if pg else 100
    pg_load = 0.0  # CPU-seconds per second demanded from postgres
    sqls = {e.src for e in system.edges if e.kind == EdgeKind.sql}
    http_children = {e.src: e.dst for e in system.edges if e.kind == EdgeKind.http}
    caches = {e.src for e in system.edges if e.kind == EdgeKind.cache}
    produces = {e.src for e in system.edges if e.kind == EdgeKind.produce}

    def db_ms(comp: str, r: float, w: float) -> float:
        rows = _f(env, comp, "DB_ROWS_SCAN", 10)
        read_ms = 0.4 + 0.015 * rows
        write_ms = 1.8 if sync else 0.5
        tot = r + w
        return (r * read_ms + w * write_ms) / tot * (2.0 / pg_cpus) if tot else 0.0

    # Walk the request path from the entrypoint. Each step returns latency contributions.
    def visit(comp: str, r: float, w: float) -> tuple[float, float, float]:
        nonlocal pg_load
        cpu_ms = _f(env, comp, "CPU_WORK_US", 200) / 1000
        cpus = _f(env, comp, "CPUS", 1.0) * _f(env, comp, "REPLICAS", 1.0)
        conc = _f(env, comp, "HTTP_MAX_CONCURRENCY", 0) * _f(env, comp, "REPLICAS", 1.0) or 1e9
        lam_c = r + w
        mu = cpus / (cpu_ms / 1000)
        extra_ms = 0.0
        down_mean = down_p95 = down_err = 0.0

        hit = 0.0
        if comp in caches and _f(env, comp, "CACHE_ENABLED", 1.0):
            ttl = _f(env, comp, "CACHE_TTL_S", 30)
            redis = next(e.dst for e in system.edges if e.src == comp and e.kind == EdgeKind.cache)
            cap_keys = _f(env, redis, "MAXMEMORY_MB", 64) * 1e6 / 2500
            frac = min(1.0, cap_keys / wl.key_space)
            hit = frac * (1 - math.exp(-r * ttl / max(wl.key_space, 1)))
            out[comp][M.CACHE_HIT_RATIO] = hit
            out[redis][M.RPS] = r
            out[redis][M.CPU_CORES] = r * 0.00002 / max(_f(env, redis, "CPUS", 0.5), 0.1) * 0.5
            extra_ms += 0.3
        if comp in produces:
            linger = _f(env, comp, "KAFKA_LINGER_MS", 10)
            batch = _f(env, comp, "KAFKA_BATCH_SIZE", 100)
            # waiting for a batch: either linger expires or the batch fills up
            fill_ms = 1000 * batch / max(w, 1e-6)
            extra_ms += (w / max(lam_c, 1e-9)) * (min(linger, fill_ms) + 1.0)
        if comp in http_children:
            down_mean, down_p95, down_err = visit(http_children[comp], r * (1 - hit), w)
            extra_ms += down_mean
        if comp in sqls:
            d = db_ms(comp, r, w)
            pool = min(_f(env, comp, "DB_POOL_SIZE", 10), pg_maxconn)
            mu = min(mu, pool / (d / 1000) if d else 1e9)
            pg_load += lam_c * d / 1000 / 2
            extra_ms += d
        mu = min(mu, conc / ((cpu_ms + extra_ms) / 1000))
        mean, p95, err = _queue(lam_c, mu, cpu_ms + extra_ms - down_mean)
        mean += down_mean
        p95 += down_p95
        err = 1 - (1 - err) * (1 - down_err)
        out[comp].update({
            M.RPS: lam_c * (1 - err), M.LATENCY_P50_MS: mean * 0.7, M.LATENCY_P95_MS: p95,
            M.LATENCY_P99_MS: p95 * 1.4, M.ERROR_RATE: err,
            M.CPU_CORES: min(cpus, lam_c * cpu_ms / 1000 * 1.1), M.MEM_MB: 20 + 0.05 * lam_c,
        })
        return mean, p95, err

    visit(system.entrypoint, reads, writes)

    # Async consumers (events system).
    for c in system.components:
        if c.kind != ComponentKind.worker:
            continue
        kafka = next(e.src for e in system.edges if e.dst == c.name and e.kind == EdgeKind.consume)
        parts = _f(env, kafka, "NUM_PARTITIONS", 3)
        reps = _f(env, c.name, "REPLICAS", 1)
        conc = _f(env, c.name, "WORKER_CONCURRENCY", 4)
        sql_child = c.name in sqls
        d = db_ms(c.name, 0, 1) if sql_child else 0.0
        cpu_ms = _f(env, c.name, "CPU_WORK_US", 500) / 1000
        parallel = min(parts, reps) * conc
        pool = min(_f(env, c.name, "DB_POOL_SIZE", 10) * reps, pg_maxconn)
        mu = min(parallel / ((cpu_ms + d) / 1000), pool / (d / 1000) if d else 1e9,
                 _f(env, c.name, "CPUS", 1.0) * reps / (cpu_ms / 1000))
        mean, p95, _ = _queue(writes, mu, cpu_ms + d)
        lag = max(0.0, writes - mu) * window_s / 2
        if lag > 0:
            mean = p95 = TIMEOUT_MS * 0.5 + lag / max(mu, 1) * 1000
        pg_load += min(writes, mu) * d / 1000 / 2
        out[c.name].update({
            M.RPS: min(writes, mu), M.LATENCY_P50_MS: mean * 0.7, M.LATENCY_P95_MS: p95,
            M.LATENCY_P99_MS: p95 * 1.4, M.ERROR_RATE: 0.0, M.CONSUMER_LAG: lag,
            M.CPU_CORES: min(_f(env, c.name, "CPUS", 1.0) * reps, min(writes, mu) * cpu_ms / 1000),
            M.MEM_MB: 20 + 5 * reps,
        })
        out[kafka][M.RPS] = writes
        out[kafka][M.CPU_CORES] = 0.05 + writes * 0.0002

    if pg:
        out[pg][M.CPU_CORES] = min(pg_cpus, pg_load)
        out[pg][M.MEM_MB] = 100 + _f(env, pg, "SHARED_BUFFERS_MB", 128)

    n = max(1, int(window_s / step_s))
    comps = []
    for c in system.components:
        summ, series = {}, {}
        for k, v in out[c.name].items():
            s = v * rng.lognormal(0, noise, size=n) if v > 0 else np.zeros(n)
            series[k] = [float(x) for x in s]
            summ[k] = float(np.mean(s))
        comps.append(ComponentState(component=c.name, summary=summ, series=series))
    entry = out[system.entrypoint]
    client = {k: entry[k] * float(rng.lognormal(0, noise)) + (1.0 if "latency" in k else 0.0)
              for k in (M.RPS, M.LATENCY_P50_MS, M.LATENCY_P95_MS, M.LATENCY_P99_MS, M.ERROR_RATE)}
    return SystemState(window_start=start, window_end=start + timedelta(seconds=window_s),
                       step_s=step_s, components=comps, client=client)


def simulate_run(run: PlannedRun, spec: SweepSpec, noise: float = 0.05) -> ExperimentRecord:
    system = load_system(run.system_id)
    rng = np.random.default_rng(run.seed)
    env0 = baseline_env(system)
    env1, _ = apply_interventions(system, env0, run.interventions)
    p = spec.protocol
    t0 = datetime(2026, 1, 1, tzinfo=UTC) + timedelta(hours=run.order_idx)
    b0 = t0 + timedelta(seconds=p.warmup_s)
    a0 = b0 + timedelta(seconds=p.window_s + p.settle_s)
    return ExperimentRecord(
        run_id=run.run_id, group_id=run.group_id, sweep_id=run.sweep_id, system=system,
        workload=run.workload, interventions=run.interventions, protocol=p,
        repeat_idx=run.repeat_idx, order_idx=run.order_idx, seed=run.seed,
        before=simulate_state(system, run.workload, env0, rng, b0, p.window_s, p.step_s, noise),
        after=simulate_state(system, run.workload, env1, rng, a0, p.window_s, p.step_s, noise),
        started_at=t0, finished_at=a0 + timedelta(seconds=p.window_s), host="synthetic",
        notes="synthetic",
    )


def synthetic_dataset(spec: SweepSpec, noise: float = 0.05) -> list[ExperimentRecord]:
    return [simulate_run(r, spec, noise) for r in plan_sweep(spec)]


