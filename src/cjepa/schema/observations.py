"""Observed system state over a measurement window."""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field

# Canonical metric names. Components report the subset that applies to them.
RPS = "rps"
LATENCY_P50_MS = "latency_p50_ms"
LATENCY_P95_MS = "latency_p95_ms"
LATENCY_P99_MS = "latency_p99_ms"
ERROR_RATE = "error_rate"
CPU_CORES = "cpu_cores"
MEM_MB = "mem_mb"
INFLIGHT = "inflight"
QUEUE_DEPTH = "queue_depth"  # requests waiting for a worker slot
CONSUMER_LAG = "consumer_lag"  # kafka
CACHE_HIT_RATIO = "cache_hit_ratio"
DB_POOL_WAIT_MS = "db_pool_wait_ms"

CORE_METRICS = (RPS, LATENCY_P50_MS, LATENCY_P95_MS, LATENCY_P99_MS, ERROR_RATE, CPU_CORES, MEM_MB)
ALL_METRICS = CORE_METRICS + (INFLIGHT, QUEUE_DEPTH, CONSUMER_LAG, CACHE_HIT_RATIO, DB_POOL_WAIT_MS)


class ComponentState(BaseModel):
    model_config = ConfigDict(extra="forbid")

    component: str
    # Window aggregate (mean over the window for rates/gauges, quantile over window for latency).
    summary: dict[str, float] = Field(default_factory=dict)
    # Time series sampled every ``SystemState.step_s`` seconds. Same keys as summary (subset ok).
    series: dict[str, list[float]] = Field(default_factory=dict)


class EdgeState(BaseModel):
    model_config = ConfigDict(extra="forbid")

    src: str
    dst: str
    summary: dict[str, float] = Field(default_factory=dict)  # client-side view: rps, p95, errors


class SystemState(BaseModel):
    model_config = ConfigDict(extra="forbid")

    window_start: datetime
    window_end: datetime
    step_s: float
    components: list[ComponentState]
    edges: list[EdgeState] = Field(default_factory=list)
    # Load generator's view of the entrypoint (k6): rps, latency quantiles, error rate.
    client: dict[str, float] = Field(default_factory=dict)

    def get(self, component: str, metric: str, default: float = float("nan")) -> float:
        for c in self.components:
            if c.component == component:
                return c.summary.get(metric, default)
        return default
