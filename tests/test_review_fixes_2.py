"""Regression tests for the PR 2 review findings."""

import subprocess
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from cjepa.data.features import missing_required
from cjepa.lab.systems import load_system
from cjepa.runner import execute
from cjepa.runner.collect import Ratio, collect_state, component_queries, grid, ratio_series
from cjepa.runner.execute import Executor, TeardownError
from cjepa.runner.sweep import plan_sweep
from cjepa.schema import RunStatus
from cjepa.schema import parquet as pqmod
from cjepa.schema.parquet import read_records, write_records
from tests.conftest import posix_cmds

T0 = datetime(2026, 1, 1, tzinfo=UTC)
T1 = T0 + timedelta(seconds=60)


class FakeProm:
    """Answers PromQL by substring. Mimics a CounterVec that has only seen 2xx codes,
    cache hits but no misses, or (absent=True) a target that was never scraped."""

    def __init__(self, absent: bool = False):
        self.absent = absent
        self.n = len(grid(T0, T1, 5))

    def range(self, query, start, end, step_s):
        if self.absent and 'service="api"' in query:
            return []
        if 'code!~"2.."' in query or 'status="error"' in query:
            return []  # no error series exported yet: all requests succeeded
        if "cjepa_requests_total" in query or "cjepa_messages_processed_total" in query:
            return [100.0] * self.n
        if 'result="hit"' in query:
            return []  # cold cache: only misses so far
        if "cjepa_cache_requests_total" in query:
            return [50.0] * self.n
        return [5.0] * self.n


@pytest.mark.parametrize("sid", ["shop", "events", "catalog"])
def test_all_success_run_has_zero_error_rate_not_missing(sid):
    system = load_system(sid)
    state = collect_state(FakeProm(), system, T0, T1, 5)
    assert state.get(system.entrypoint, "error_rate") == 0.0
    if sid == "catalog":
        assert state.get("api", "cache_hit_ratio") == 0.0

    from cjepa.schema.experiment import ExperimentRecord, Workload

    rec = ExperimentRecord(run_id="r", group_id="g", sweep_id="s", system=system,
                           workload=Workload(rps=100), before=state, after=state)
    assert missing_required(rec) == []


def test_absent_telemetry_stays_missing():
    system = load_system("shop")
    state = collect_state(FakeProm(absent=True), system, T0, T1, 5)
    assert not state.has("api", "error_rate") and not state.has("api", "rps")


def test_ratio_series_rules():
    nan = float("nan")
    assert ratio_series([], [10.0, 10.0]) == [0.0, 0.0]  # numerator not exported yet
    assert ratio_series([1.0, nan], [10.0, 10.0]) == [0.1, 0.0]  # gap in numerator
    out = ratio_series([1.0], [nan])
    assert out[0] != out[0]  # denominator missing -> NaN
    assert ratio_series([1.0], []) == []  # no traffic series at all -> not observed
    assert isinstance(component_queries(load_system("shop"), "api")["error_rate"], Ratio)


# --- ramp/spike profile -----------------------------------------------------------


def test_k6_gets_nominal_profile_and_margin_separately(tiny_spec, tmp_path):
    r = next(x for x in plan_sweep(tiny_spec) if not x.is_control)
    ex = Executor(tiny_spec, tmp_path, dry_run=True)
    ex.run_one(r)
    cmd = next(c for c in ex.commands if " k6 run " in c)
    p = tiny_spec.protocol
    profile = int(cmd.split("PROFILE_S=")[1].split()[0])
    total = int(cmd.split("DURATION_S=")[1].split()[0])
    assert profile == int(p.warmup_s + 2 * p.window_s + p.settle_s)
    assert total == profile + execute.K6_MAX_EXTRA_S


# --- teardown failures ------------------------------------------------------------


def test_failed_down_during_switch_stops_the_sweep(tiny_spec, tmp_path, monkeypatch):
    runs = plan_sweep(tiny_spec)
    shop = next(r for r in runs if r.system_id == "shop")
    events = next(r for r in runs if r.system_id == "events")
    calls = []

    def fake_exec(cmd, commands, dry_run, background=False, check=True):
        c = posix_cmds([" ".join(str(x) for x in cmd)])[0]
        calls.append(c)
        commands.append(c)
        if "systems/shop/compose.yml" in c and " down " in c and check and any(
            "systems/shop/compose.yml" in x and " up -d --wait" in x for x in calls
        ):
            raise subprocess.CalledProcessError(1, cmd, "Error: device or resource busy")

    monkeypatch.setattr(execute, "_exec", fake_exec)
    monkeypatch.setattr(execute, "TEARDOWN_RETRY_S", 0)
    monkeypatch.setattr(execute, "collect_state", lambda *a, **k: None)

    ex = Executor(tiny_spec, tmp_path)
    ex._sleep = lambda s: None
    # shop run "succeeds" up to collection; make it fail cheaply after up so the
    # project is active, then the switch to events must not start anything.
    monkeypatch.setattr(execute, "k6_coverage_ok", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("x")))
    with pytest.raises(TeardownError, match="cjepa-shop"):
        ex.run_all([shop, events])
    assert not any("systems/events/compose.yml" in c and " up " in c for c in calls)
    assert ex._active is not None and ex._active.system_id == "shop"
    # The shop row is recorded as failed and will be retried on resume.
    assert shop.run_id not in ex.done_run_ids()
    assert not (tmp_path / "records" / f"{events.run_id}.parquet").exists()


def test_teardown_forgets_project_only_after_success(tiny_spec, tmp_path, monkeypatch):
    attempts = []

    def flaky(cmd, commands, dry_run, background=False, check=True):
        attempts.append(cmd)
        if len(attempts) < 2:
            raise subprocess.CalledProcessError(1, cmd)

    monkeypatch.setattr(execute, "_exec", flaky)
    monkeypatch.setattr(execute, "TEARDOWN_RETRY_S", 0)
    ex = Executor(tiny_spec, tmp_path)
    ex._active = execute.Compose("shop", tmp_path / "x.env", commands=ex.commands)
    ex.teardown()
    assert len(attempts) == 2 and ex._active is None


# --- overlapping Parquet writes ---------------------------------------------------


def test_overlapping_writes_to_same_destination(tiny_records, tmp_path, monkeypatch):
    dest = tmp_path / "records" / "same.parquet"
    real = pq.write_table
    started = threading.Barrier(2)

    def slow_write(table, where, *a, **k):
        started.wait()  # both writers are mid-write at the same time
        real(table, where, *a, **k)
        time.sleep(0.05)

    monkeypatch.setattr(pqmod.pq, "write_table", slow_write)
    batches = [tiny_records[:3], tiny_records[3:5]]
    errors = []

    def writer(b):
        try:
            write_records(b, dest)
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    threads = [threading.Thread(target=writer, args=(b,)) for b in batches]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    back = read_records(dest)  # complete file from exactly one writer
    assert [r.run_id for r in back] in ([r.run_id for r in b] for b in batches)
    assert sorted(p.name for p in dest.parent.iterdir()) == ["same.parquet"]  # no temp left


def test_resume_retries_failed_rows(tiny_spec, tiny_records, tmp_path):
    out = tmp_path / "records"
    ok, bad = tiny_records[0], tiny_records[1].model_copy(update={"status": RunStatus.failed})
    write_records([ok], out / f"{ok.run_id}.parquet")
    write_records([bad], out / f"{bad.run_id}.parquet")
    assert Executor(tiny_spec, tmp_path).done_run_ids() == {ok.run_id}


def test_container_cli_and_overrides_from_env(tiny_spec, tmp_path, monkeypatch):
    monkeypatch.setenv("CJEPA_CONTAINER_CLI", "podman")
    monkeypatch.setenv("CJEPA_COMPOSE_OVERRIDES", "common/podman.override.yml")
    r = next(x for x in plan_sweep(tiny_spec) if x.system_id == "shop" and not x.is_control)
    ex = Executor(tiny_spec, tmp_path, dry_run=True)
    ex.run_one(r)
    import shlex

    from cjepa.lab.systems import LAB_DIR

    up = shlex.split(next(c for c in ex.commands if " up -d --wait" in c))
    override = str(LAB_DIR / "common" / "podman.override.yml")
    assert up[:2] == ["podman", "compose"]
    i = up.index(override)  # the exact path podman receives, on any platform
    assert up[i - 1] == "-f" and (LAB_DIR / "common" / "podman.override.yml").exists()
    assert any(c.startswith("podman kill --signal SIGINT") for c in ex.commands)


@pytest.mark.parametrize(("env", "explicit", "want"), [
    (None, None, "http://127.0.0.1:9090"),
    ("", None, "http://127.0.0.1:9090"),  # empty behaves like compose's :- fallback
    ("19090", None, "http://127.0.0.1:19090"),
    ("19090", "http://10.0.0.5:9999", "http://10.0.0.5:9999"),  # explicit URL wins
])
def test_prometheus_url_resolution(tiny_spec, tmp_path, monkeypatch, env, explicit, want):
    if env is None:
        monkeypatch.delenv("LAB_PROMETHEUS_PORT", raising=False)
    else:
        monkeypatch.setenv("LAB_PROMETHEUS_PORT", env)
    ex = Executor(tiny_spec, tmp_path, prom_url=explicit, dry_run=True)
    assert ex.prom_url == want and ex.prom.base_url == want


def test_cli_passes_prometheus_through(tiny_spec, tmp_path, monkeypatch):
    from cjepa import cli
    from cjepa.runner import execute as ex_mod

    seen = {}

    class Spy(ex_mod.Executor):
        def __init__(self, *a, **k):
            super().__init__(*a, **k)
            seen["url"] = self.prom_url

        def run_all(self, runs, rerun=frozenset()):
            pass

    monkeypatch.setattr(ex_mod, "Executor", Spy)
    monkeypatch.setenv("LAB_PROMETHEUS_PORT", "19090")
    spec = str(Path(__file__).parent / "fixtures" / "tiny-sweep.yaml")
    cli.main(["sweep", "run", spec, "--out", str(tmp_path), "--dry-run", "--limit", "1"])
    assert seen["url"] == "http://127.0.0.1:19090"
    cli.main(["sweep", "run", spec, "--out", str(tmp_path), "--dry-run", "--limit", "1",
              "--prometheus", "http://127.0.0.1:1"])
    assert seen["url"] == "http://127.0.0.1:1"
