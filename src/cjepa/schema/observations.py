"""Observed system state over a measurement window."""

from __future__ import annotations

import math
from datetime import datetime
from typing import Annotated

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field


def _missing_to_none(v):
    """NaN/inf mean "no observation". Store them as None so JSON round-trips exactly."""
    if isinstance(v, float) and not math.isfinite(v):
        return None
    return v


# A metric value: a finite float, or None when the metric was not observed.
Value = Annotated[float | None, BeforeValidator(_missing_to_none)]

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
    # None = not observed (empty query, scrape gap); never confuse it with a measured 0.
    summary: dict[str, Value] = Field(default_factory=dict)
    # Time series sampled every ``SystemState.step_s`` seconds. Same keys as summary (subset ok).
    series: dict[str, list[Value]] = Field(default_factory=dict)


class EdgeState(BaseModel):
    model_config = ConfigDict(extra="forbid")

    src: str
    dst: str
    summary: dict[str, Value] = Field(default_factory=dict)  # client-side view: rps, p95, errors


class SystemState(BaseModel):
    model_config = ConfigDict(extra="forbid")

    window_start: datetime
    window_end: datetime
    step_s: float
    components: list[ComponentState]
    edges: list[EdgeState] = Field(default_factory=list)
    # Load generator's view of the entrypoint (k6): rps, latency quantiles, error rate.
    client: dict[str, Value] = Field(default_factory=dict)

    def get(self, component: str, metric: str, default: float = float("nan")) -> float:
        """Window summary of one metric; ``default`` (NaN) when it was not observed."""
        for c in self.components:
            if c.component == component:
                v = c.summary.get(metric)
                return default if v is None else v
        return default

    def has(self, component: str, metric: str) -> bool:
        return math.isfinite(self.get(component, metric))
