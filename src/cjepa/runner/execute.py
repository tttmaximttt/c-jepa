"""Execute planned runs against the lab with docker compose.

Per run (see ``Protocol``):

    reset (down -v, up --wait) -> start k6 for the whole run ->
    warmup -> BEFORE window -> apply interventions (recreate touched components) ->
    settle -> AFTER window -> collect Prometheus + k6 -> write one Parquet file

Each run writes ``<out>/records/<run_id>.parquet``, so a crashed sweep resumes by
skipping run ids that already have a file.
"""

from __future__ import annotations

import logging
import platform
import shlex
import subprocess
import time
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path

import numpy as np

from cjepa.lab.systems import (
    apply_interventions,
    baseline_env,
    compose_file,
    load_system,
    render_env,
)
from cjepa.runner.collect import PromClient, collect_state, k6_window_metrics, utcnow
from cjepa.runner.sweep import PlannedRun, SweepSpec
from cjepa.schema import observations as M
from cjepa.schema.experiment import ExperimentRecord, Protocol, RunStatus
from cjepa.schema.parquet import write_records

log = logging.getLogger(__name__)

# Before-window stability rule: coefficient of variation of the entrypoint's RPS series.
MAX_BEFORE_RPS_CV = 0.15


@dataclass
class Compose:
    system_id: str
    env_file: Path
    dry_run: bool = False
    commands: list[str] = field(default_factory=list)

    def _base(self) -> list[str]:
        return ["docker", "compose", "-f", str(compose_file(self.system_id)), "--env-file", str(self.env_file)]

    def run(self, *args: str, background: bool = False) -> subprocess.Popen | None:
        cmd = self._base() + list(args)
        self.commands.append(shlex.join(cmd))
        log.info("$ %s", shlex.join(cmd))
        if self.dry_run:
            return None
        if background:
            return subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        subprocess.run(cmd, check=True)
        return None


def _git_sha() -> str | None:
    try:
        return subprocess.run(
            ["git", "rev-parse", "HEAD"], capture_output=True, text=True, check=True
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


class Executor:
    def __init__(self, spec: SweepSpec, out_dir: Path, prom_url: str = "http://localhost:9090", dry_run=False):
        self.spec = spec
        self.protocol: Protocol = spec.protocol
        self.out_dir = Path(out_dir)
        self.prom = PromClient(prom_url)
        self.dry_run = dry_run
        self.git_sha = _git_sha()

    def _sleep(self, seconds: float) -> None:
        if not self.dry_run:
            time.sleep(seconds)

    def done_run_ids(self) -> set[str]:
        return {p.stem for p in (self.out_dir / "records").glob("*.parquet")}

    def run_all(self, runs: list[PlannedRun]) -> None:
        done = self.done_run_ids()
        built: set[str] = set()
        for r in runs:
            if r.run_id in done:
                log.info("skip %s (done)", r.run_id)
                continue
            if r.system_id not in built and not self.dry_run:
                env_file = self._write_env(r, baseline_env(load_system(r.system_id)), "build")
                Compose(r.system_id, env_file).run("build")
                built.add(r.system_id)
            self.run_one(r)

    def _run_dir(self, r: PlannedRun) -> Path:
        d = self.out_dir / "runs" / r.run_id
        d.mkdir(parents=True, exist_ok=True)
        return d

    def _write_env(self, r: PlannedRun, env: dict[str, str], name: str) -> Path:
        p = self._run_dir(r) / f"{name}.env"
        p.write_text(render_env(env))
        return p

    def run_one(self, r: PlannedRun) -> ExperimentRecord | None:
        p = self.protocol
        system = load_system(r.system_id)
        run_dir = self._run_dir(r)
        env0 = baseline_env(system)
        env1, touched = apply_interventions(system, env0, r.interventions)
        env0_file = self._write_env(r, env0, "before")
        env1_file = self._write_env(r, env1, "after")
        c0 = Compose(r.system_id, env0_file, self.dry_run)
        c1 = Compose(r.system_id, env1_file, self.dry_run, c0.commands)

        started = utcnow()
        status = RunStatus.ok
        notes = ""
        try:
            if p.reset:
                c0.run("down", "-v", "--remove-orphans")
            c0.run("up", "-d", "--wait")
            total = p.warmup_s + p.window_s + p.settle_s + p.window_s + 10
            wl = r.workload
            k6 = c0.run(
                "run", "--rm", "-v", f"{run_dir.resolve()}:/out",
                "-e", f"FAMILY={wl.family.value}", "-e", f"RPS={wl.rps}",
                "-e", f"DURATION_S={int(total)}", "-e", f"READ_RATIO={wl.read_ratio}",
                "-e", f"KEY_SPACE={wl.key_space}", "-e", f"SEED={r.seed}",
                "k6", "run", "--quiet", "--out", "csv=/out/k6.csv.gz", "/scripts/workload.js",
                background=True,
            )
            self._sleep(p.warmup_s)
            b0 = utcnow()
            self._sleep(p.window_s)
            b1 = utcnow()

            ts = utcnow()
            for iv in r.interventions:
                iv.timestamp = ts
            for comp in sorted(touched):
                c1.run("up", "-d", "--no-deps", "--force-recreate", "--wait", comp)

            self._sleep(p.settle_s)
            a0 = utcnow()
            self._sleep(p.window_s)
            a1 = utcnow()

            if k6 is not None:
                _, err = k6.communicate(timeout=120)
                if k6.returncode not in (0, 99):  # 99 = thresholds crossed, still valid data
                    raise RuntimeError(f"k6 failed ({k6.returncode}): {err.decode()[-500:]}")
            if self.dry_run:
                return None

            csv = run_dir / "k6.csv.gz"
            before = collect_state(self.prom, system, b0, b1, p.step_s, k6_window_metrics(csv, b0, b1))
            after = collect_state(self.prom, system, a0, a1, p.step_s, k6_window_metrics(csv, a0, a1))
            rps = None
            for cs in before.components:
                if cs.component == system.entrypoint:
                    rps = cs.series.get(M.RPS)
            if rps:
                arr = np.asarray(rps, dtype=float)
                cv = float(np.nanstd(arr) / max(np.nanmean(arr), 1e-9))
                if cv > MAX_BEFORE_RPS_CV and wl.family.value in ("steady", "read_heavy", "write_heavy"):
                    status, notes = RunStatus.unstable, f"before-window rps cv={cv:.2f}"
        except Exception as e:  # keep a row for bookkeeping; excluded from training
            log.exception("run %s failed", r.run_id)
            if self.dry_run:
                raise
            status, notes = RunStatus.failed, f"{type(e).__name__}: {e}"[:500]
            before = after = None

        rec = ExperimentRecord(
            run_id=r.run_id,
            group_id=r.group_id,
            sweep_id=r.sweep_id,
            system=system,
            workload=r.workload,
            interventions=r.interventions,
            protocol=p,
            repeat_idx=r.repeat_idx,
            order_idx=r.order_idx,
            seed=r.seed,
            before=before,
            after=after,
            status=status,
            started_at=started,
            finished_at=utcnow(),
            host=platform.node(),
            lab_git_sha=self.git_sha,
            notes=notes,
        )
        write_records([rec], self.out_dir / "records" / f"{r.run_id}.parquet")
        return rec


def run_duration(p: Protocol) -> timedelta:
    return timedelta(seconds=p.warmup_s + 2 * p.window_s + p.settle_s)
