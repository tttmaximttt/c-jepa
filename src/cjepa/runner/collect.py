"""Turn Prometheus metrics and the k6 CSV into ``SystemState`` for a time window."""

from __future__ import annotations

import gzip
import math
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import numpy as np

from cjepa.schema import observations as M
from cjepa.schema.observations import ComponentState, EdgeState, SystemState
from cjepa.schema.system import ComponentKind, EdgeKind, SystemSpec

APP_KINDS = {ComponentKind.api, ComponentKind.service, ComponentKind.worker}
RATE = "15s"  # rate() window; >= 3x the 5 s scrape interval


@dataclass(frozen=True)
class Ratio:
    """numerator / denominator, computed in Python so that an absent numerator series
    (a Prometheus CounterVec only exports label values it has seen, e.g. no non-2xx
    codes yet) counts as 0 whenever the denominator traffic was observed, while an
    absent denominator stays "not observed"."""

    num: str
    den: str


Query = str | Ratio


def _rate_sum(metric: str, sel: str) -> str:
    return f"sum(rate({metric}{{{sel}}}[{RATE}]))"


def _hq(q: float, metric: str, sel: str) -> str:
    return f"1000 * histogram_quantile({q}, sum by (le) (rate({metric}_bucket{{{sel}}}[{RATE}])))"


def component_queries(system: SystemSpec, component: str) -> dict[str, Query]:
    """PromQL per canonical metric for one component."""
    comp = system.component(component)
    project = f"cjepa-{system.system_id}"
    cad = (
        f'container_label_com_docker_compose_project="{project}",'
        f'container_label_com_docker_compose_service="{component}"'
    )
    q: dict[str, Query] = {
        M.CPU_CORES: f"sum(rate(container_cpu_usage_seconds_total{{{cad}}}[{RATE}]))",
        M.MEM_MB: f"sum(container_memory_working_set_bytes{{{cad}}}) / 1e6",
    }
    if comp.kind not in APP_KINDS:
        return q
    s = f'service="{component}"'
    lat = "cjepa_request_duration_seconds"
    if comp.kind == ComponentKind.worker:
        q[M.RPS] = f"sum(rate(cjepa_messages_processed_total{{{s}}}[{RATE}]))"
        q[M.ERROR_RATE] = Ratio(
            _rate_sum("cjepa_messages_processed_total", f'{s},status="error"'),
            _rate_sum("cjepa_messages_processed_total", s),
        )
        q[M.CONSUMER_LAG] = f"sum(cjepa_consumer_lag{{{s}}})"
    else:
        q[M.RPS] = f"sum(rate(cjepa_requests_total{{{s}}}[{RATE}]))"
        q[M.ERROR_RATE] = Ratio(
            _rate_sum("cjepa_requests_total", f'{s},code!~"2.."'),
            _rate_sum("cjepa_requests_total", s),
        )
        q[M.QUEUE_DEPTH] = f"sum(cjepa_queue_depth{{{s}}})"
    q[M.LATENCY_P50_MS] = _hq(0.5, lat, s)
    q[M.LATENCY_P95_MS] = _hq(0.95, lat, s)
    q[M.LATENCY_P99_MS] = _hq(0.99, lat, s)
    q[M.INFLIGHT] = f"sum(cjepa_inflight{{{s}}})"
    if "CACHE_TTL_S" in comp.config:
        q[M.CACHE_HIT_RATIO] = Ratio(
            _rate_sum("cjepa_cache_requests_total", f'{s},result="hit"'),
            _rate_sum("cjepa_cache_requests_total", s),
        )
    if "DB_POOL_SIZE" in comp.config:
        # ms spent waiting for a pool connection per second of wall time
        q[M.DB_POOL_WAIT_MS] = f"1000 * sum(deriv(cjepa_db_pool_acquire_seconds_total{{{s}}}[{RATE}]))"
    return q


def edge_queries(system: SystemSpec, src: str, dst: str) -> dict[str, str]:
    s = f'service="{src}",target=~"http://{dst}:.*"'
    return {
        M.RPS: f"sum(rate(cjepa_downstream_duration_seconds_count{{{s}}}[{RATE}]))",
        M.LATENCY_P95_MS: _hq(0.95, "cjepa_downstream_duration_seconds", s),
    }


class PromClient:
    # 127.0.0.1, not localhost: on Windows localhost resolves to ::1 first, and Podman's
    # port forward accepts IPv6 connections there but never answers, so every query hangs.
    def __init__(self, base_url: str = "http://127.0.0.1:9090"):
        self.base_url = base_url.rstrip("/")

    def range(self, query: str, start: datetime, end: datetime, step_s: float) -> list[float]:
        """Values on the fixed grid start, start+step, ... <= end (NaN where Prometheus
        returned no sample), or [] if the query returned no series at all."""
        import requests  # optional dependency: pip install -e '.[lab]'

        r = requests.get(
            f"{self.base_url}/api/v1/query_range",
            params={"query": query, "start": start.timestamp(), "end": end.timestamp(), "step": step_s},
            timeout=(5, 30),  # fail fast on a dead connect
        )
        r.raise_for_status()
        result = r.json()["data"]["result"]
        if not result:
            return []
        return align(result[0]["values"], start, end, step_s)


def grid(start: datetime, end: datetime, step_s: float) -> list[float]:
    n = math.floor((end.timestamp() - start.timestamp()) / step_s + 1e-9) + 1
    return [start.timestamp() + i * step_s for i in range(n)]


def align(values: list, start: datetime, end: datetime, step_s: float) -> list[float]:
    by_ts = {round(float(t), 3): _num(v) for t, v in values}
    return [by_ts.get(round(t, 3), float("nan")) for t in grid(start, end, step_s)]


def ratio_series(num: list[float], den: list[float]) -> list[float]:
    """Element-wise num/den. Missing den -> NaN (not observed); missing num where den was
    observed -> 0 (the counter just has not been created for that label yet)."""
    if not den:
        return []
    if not num:
        num = [float("nan")] * len(den)
    out = []
    for n, d in zip(num, den):
        if math.isnan(d) or d <= 0:
            out.append(float("nan"))  # no traffic observed: the ratio is undefined
        else:
            out.append((0.0 if math.isnan(n) else n) / d)
    return out


def _query_range(prom, q: Query, start: datetime, end: datetime, step_s: float) -> list[float]:
    if isinstance(q, Ratio):
        return ratio_series(prom.range(q.num, start, end, step_s), prom.range(q.den, start, end, step_s))
    return prom.range(q, start, end, step_s)


def _num(v: str) -> float:
    try:
        x = float(v)
    except ValueError:
        return float("nan")
    return x if math.isfinite(x) else float("nan")


def _summary(series: list[float]) -> float:
    arr = np.asarray(series, dtype=float)
    return float(np.nanmean(arr)) if arr.size and not np.all(np.isnan(arr)) else float("nan")


def collect_state(
    prom: PromClient,
    system: SystemSpec,
    start: datetime,
    end: datetime,
    step_s: float,
    client: dict[str, float] | None = None,
) -> SystemState:
    comps = []
    for c in system.components:
        series = {m: _query_range(prom, q, start, end, step_s)
                  for m, q in component_queries(system, c.name).items()}
        series = {m: s for m, s in series.items() if s and not all(math.isnan(x) for x in s)}
        comps.append(
            ComponentState(component=c.name, summary={m: _summary(s) for m, s in series.items()}, series=series)
        )
    edges = []
    for e in system.edges:
        if e.kind != EdgeKind.http:
            continue
        summ = {m: _summary(prom.range(q, start, end, step_s)) for m, q in edge_queries(system, e.src, e.dst).items()}
        edges.append(EdgeState(src=e.src, dst=e.dst, summary=summ))
    return SystemState(
        window_start=start, window_end=end, step_s=step_s, components=comps, edges=edges, client=client or {}
    )


def _read_k6(csv_path: Path, extra: tuple[str, ...] = ()):
    import pandas as pd

    cols = ["metric_name", "timestamp", "metric_value", *extra]
    opener = gzip.open if csv_path.suffix == ".gz" else open
    with opener(csv_path, "rt") as f:
        # Columns k6 did not write (older versions) are read as all-missing.
        df = pd.read_csv(f, usecols=lambda c: c in cols)
    for c in cols:
        if c not in df.columns:
            df[c] = np.nan
    return df


# k6 error codes that mean the load generator could not reach the address it resolved:
# DNS failures (1100-1199) and dial timeouts (1211). After a container is recreated these
# come from a stale address on the client side, not from the system under test.
# Refused (1212) and reset (1220) connections are left out: a crashing service causes
# them, and that is a real effect of the intervention.
STALE_ADDRESS_CODES = frozenset({*range(1100, 1200), 1211})


def k6_stale_address_errors(csv_path: Path, start: datetime, end: datetime) -> tuple[int, int]:
    """(requests that failed with a DNS error or dial timeout, all requests) in [start, end)."""
    if not csv_path.exists():
        return 0, 0
    df = _read_k6(csv_path, extra=("error_code",))
    t0, t1 = start.timestamp(), end.timestamp()
    reqs = df[(df.metric_name == "http_reqs") & (df.timestamp >= t0) & (df.timestamp < t1)]
    codes = _numeric(reqs.error_code)
    return int(np.isin(codes, list(STALE_ADDRESS_CODES)).sum()), len(reqs)


def _numeric(s):
    import pandas as pd

    return pd.to_numeric(s, errors="coerce").to_numpy(dtype=float)


def k6_coverage_ok(csv_path: Path, start: datetime, end: datetime, max_gap_s: float = 5.0) -> bool:
    """True if k6 sent requests throughout [start, end): no gap longer than
    ``max_gap_s`` at the start, the end or in between."""
    if not csv_path.exists():
        return False
    df = _read_k6(csv_path)
    t0, t1 = start.timestamp(), end.timestamp()
    ts = np.sort(df[(df.metric_name == "http_reqs") & (df.timestamp >= t0) & (df.timestamp < t1)]
                 .timestamp.to_numpy(dtype=float))
    if ts.size == 0:
        return False
    edges = np.concatenate([[t0], ts, [t1]])
    return bool(np.diff(edges).max() <= max_gap_s)


def k6_window_metrics(csv_path: Path, start: datetime, end: datetime) -> dict[str, float]:
    """Client-side metrics for [start, end) from k6's ``--out csv`` file."""
    df = _read_k6(csv_path)
    t0, t1 = start.timestamp(), end.timestamp()
    df = df[(df.timestamp >= t0) & (df.timestamp < t1)]
    dur = df[df.metric_name == "http_req_duration"].metric_value
    failed = df[df.metric_name == "http_req_failed"].metric_value
    span = max(t1 - t0, 1e-9)
    if dur.empty:
        return {}
    return {
        M.RPS: len(dur) / span,
        M.LATENCY_P50_MS: float(np.percentile(dur, 50)),
        M.LATENCY_P95_MS: float(np.percentile(dur, 95)),
        M.LATENCY_P99_MS: float(np.percentile(dur, 99)),
        M.ERROR_RATE: float(failed.mean()) if not failed.empty else float("nan"),
    }


def utcnow() -> datetime:
    return datetime.now(UTC)
