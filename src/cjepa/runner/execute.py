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
import os
import platform
import re
import shlex
import shutil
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
from cjepa.runner.collect import (
    PromClient,
    collect_state,
    k6_coverage_ok,
    k6_stale_address_errors,
    k6_window_metrics,
    utcnow,
)
from cjepa.runner.sweep import PlannedRun, SweepSpec
from cjepa.schema import observations as M
from cjepa.schema.experiment import ExperimentRecord, Protocol, RunStatus
from cjepa.schema.parquet import SUPERSEDED_DIR, write_records

log = logging.getLogger(__name__)

# Before-window stability rule: coefficient of variation of the entrypoint's RPS series.
MAX_BEFORE_RPS_CV = 0.15
# k6 runs with a generous upper bound and is stopped explicitly after the after-window,
# so slow recreations can never end the load early.
K6_MAX_EXTRA_S = 1800
K6_OK_EXIT_CODES = (0, 99, 105)  # ok, thresholds crossed, stopped by signal
# Share of a window's requests that may fail with a DNS error or dial timeout before the
# run is marked incomplete (the client was dialing a stale address, see collect.py).
MAX_STALE_ADDRESS_FRAC = 0.001
TEARDOWN_ATTEMPTS = 3
TEARDOWN_RETRY_S = 5.0


class TeardownError(RuntimeError):
    """A compose project could not be stopped. The sweep stops: starting another
    project would fail on the ports and record failed rows that a resume would skip."""


def default_prometheus_url() -> str:
    """Where the lab's Prometheus is published: LAB_PROMETHEUS_PORT (empty or unset means
    9090, like compose's ``:-`` fallback), on 127.0.0.1 (Windows resolves localhost to
    ::1 first, which Podman's port forward accepts but never answers)."""
    port = os.environ.get("LAB_PROMETHEUS_PORT") or "9090"
    return f"http://127.0.0.1:{port}"


def container_cli() -> str:
    """Container CLI: ``docker`` (default) or ``podman``, from CJEPA_CONTAINER_CLI."""
    return os.environ.get("CJEPA_CONTAINER_CLI", "docker")


def extra_compose_files() -> list[str]:
    """Override files added after the system's compose file, from CJEPA_COMPOSE_OVERRIDES
    (comma-separated; relative paths are resolved against lab/). Example for Podman:
    CJEPA_COMPOSE_OVERRIDES=common/podman.override.yml"""
    from cjepa.lab.systems import LAB_DIR

    raw = os.environ.get("CJEPA_COMPOSE_OVERRIDES", "")
    out = []
    for part in filter(None, (x.strip() for x in raw.split(","))):
        p = Path(part)
        out.append(str(p if p.is_absolute() else LAB_DIR / p))
    return out


@dataclass
class Compose:
    system_id: str
    env_file: Path
    dry_run: bool = False
    commands: list[str] = field(default_factory=list)

    def _base(self) -> list[str]:
        files = [str(compose_file(self.system_id)), *extra_compose_files()]
        return [container_cli(), "compose", *(a for f in files for a in ("-f", f)), "--env-file", str(self.env_file)]

    def run(self, *args: str, background: bool = False, check: bool = True) -> subprocess.Popen | None:
        return _exec(self._base() + list(args), self.commands, self.dry_run, background, check)

    def container_ids(self) -> dict[str, str] | None:
        """Service name -> container id for this project's containers, or None when the
        snapshot could not be taken. Docker names containers ``<project>-<service>-1``,
        podman-compose ``<project>_<service>_1``."""
        if self.dry_run:
            return {}
        try:
            res = subprocess.run(
                [container_cli(), "ps", "-a", "--format", "{{.ID}} {{.Names}}"],
                capture_output=True, text=True, check=False,
            )
        except OSError:
            return None
        if res.returncode != 0:
            return None
        return parse_container_ids(res.stdout, project_name(self.system_id))


def project_name(system_id: str) -> str:
    """The compose project: the top-level ``name:`` of the system's compose file
    (``cjepa-<system>``), else the file's directory, as compose itself does."""
    import yaml

    f = compose_file(system_id)
    name = (yaml.safe_load(Path(f).read_text()) or {}).get("name")
    return str(name) if name else Path(f).parent.name


def parse_container_ids(ps_output: str, project: str) -> dict[str, str]:
    pat = re.compile(rf"^{re.escape(project)}[-_](.+)[-_]\d+$")
    ids: dict[str, str] = {}
    for line in ps_output.splitlines():
        parts = line.split()
        if len(parts) == 2 and (m := pat.match(parts[1])):
            ids[m.group(1)] = parts[0]
    return ids


def also_recreated(before: dict[str, str] | None, after: dict[str, str] | None,
                   touched: set[str]) -> list[str] | None:
    """Services that were not touched but got a new container. ``--no-deps`` should prevent
    this; podman-compose ignores it and recreates dependents too. Only services present in
    both snapshots with different ids count. None when either snapshot is unavailable."""
    if before is None or after is None:
        return None
    return sorted(s for s, cid in before.items()
                  if s not in touched and s in after and after[s] != cid)


def recreation_note(extra: list[str] | None) -> str:
    if extra is None:
        return "recreation check unavailable"
    return f"also recreated: {', '.join(extra)}" if extra else ""


def _exec(cmd: list[str], commands: list[str], dry_run: bool, background: bool = False, check: bool = True):
    commands.append(shlex.join(cmd))
    log.info("$ %s", shlex.join(cmd))
    if dry_run:
        return None
    if background:
        return subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    subprocess.run(cmd, check=check)
    return None


def _git_sha() -> str | None:
    try:
        return subprocess.run(
            ["git", "rev-parse", "HEAD"], capture_output=True, text=True, check=True
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


class Executor:
    def __init__(self, spec: SweepSpec, out_dir: Path, prom_url: str | None = None, dry_run=False):
        self.spec = spec
        self.protocol: Protocol = spec.protocol
        self.out_dir = Path(out_dir)
        self.prom_url = prom_url or default_prometheus_url()
        self.prom = PromClient(self.prom_url)
        self.dry_run = dry_run
        self.git_sha = _git_sha()
        self.commands: list[str] = []
        # The compose project that currently owns the host ports (API and Prometheus).
        self._active: Compose | None = None
        # Runs whose existing record is replaced (``sweep run --rerun``).
        self._rerun: frozenset[str] = frozenset()

    def _sleep(self, seconds: float) -> None:
        if not self.dry_run:
            time.sleep(seconds)

    def _compose(self, system_id: str, env_file: Path) -> Compose:
        return Compose(system_id, env_file, self.dry_run, self.commands)

    def done_run_ids(self) -> set[str]:
        """Runs with a record that a resume should skip. ``failed`` rows (runner or
        infrastructure errors) are retried: their file is overwritten."""
        import pyarrow.parquet as pq

        done = set()
        for f in (self.out_dir / "records").glob("*.parquet"):
            statuses = pq.read_table(f, columns=["status"]).column("status").to_pylist()
            if RunStatus.failed.value not in statuses:
                done.add(f.stem)
        return done

    def teardown(self) -> None:
        """Stop the active project (all its containers and volumes). Safe to call twice.
        The project is forgotten only once ``down`` succeeded; otherwise TeardownError."""
        if self._active is None:
            return
        last: Exception | None = None
        for attempt in range(TEARDOWN_ATTEMPTS):
            try:
                self._active.run("down", "-v", "--remove-orphans", check=True)
            except (subprocess.CalledProcessError, OSError) as e:
                last = e
                log.warning("teardown of cjepa-%s failed (attempt %d): %s",
                            self._active.system_id, attempt + 1, e)
                self._sleep(TEARDOWN_RETRY_S)
                continue
            self._active = None
            return
        sid = self._active.system_id
        raise TeardownError(
            f"could not stop compose project cjepa-{sid} after {TEARDOWN_ATTEMPTS} attempts ({last}). "
            f"Its host ports (API, Prometheus) may still be in use. Stop it by hand "
            f"(docker compose -p cjepa-{sid} down -v) and resume the sweep."
        )

    def _write_record(self, rec: ExperimentRecord) -> None:
        """Write a run's record. For a rerun the old record is archived only now, when its
        replacement is ready, and stays active until the new file atomically replaces it.
        If the write fails, the old record is still active and nothing is archived."""
        archived = self.supersede(rec.run_id) if rec.run_id in self._rerun else None
        try:
            write_records([rec], self.out_dir / "records" / f"{rec.run_id}.parquet")
        except BaseException:
            if archived is not None:
                archived.unlink(missing_ok=True)
            raise

    def supersede(self, run_id: str) -> Path | None:
        """Archive a run's record in records/superseded/ so a rerun does not lose the old
        row. The active file is left in place for write_records() to replace. Returns the
        archived path, or None if there was nothing to archive."""
        f = self.out_dir / "records" / f"{run_id}.parquet"
        if self.dry_run or not f.exists():
            return None
        dest = self.out_dir / "records" / SUPERSEDED_DIR
        dest.mkdir(parents=True, exist_ok=True)
        archived = dest / f"{run_id}.{utcnow().strftime('%Y%m%dT%H%M%S%fZ')}.parquet"
        try:
            shutil.copy2(f, archived)
        except BaseException:
            archived.unlink(missing_ok=True)
            raise
        return archived

    def run_all(self, runs: list[PlannedRun], rerun: frozenset[str] = frozenset()) -> None:
        """Run what has no record yet. Runs in ``rerun`` are done again even if they have
        one. An old record stays active until its replacement is written, and a copy is kept in
        records/superseded/ (see _write_record). Ids in ``rerun`` but not in ``runs`` (cut by
        --limit, say) are left alone."""
        self._rerun = frozenset(rerun) & {r.run_id for r in runs}
        done = self.done_run_ids() - self._rerun
        built: set[str] = set()
        try:
            for r in runs:
                if r.run_id in done:
                    log.info("skip %s (done)", r.run_id)
                    continue
                if r.system_id not in built:
                    env_file = self._write_env(r, baseline_env(load_system(r.system_id)), "build")
                    self._compose(r.system_id, env_file).run("build")
                    built.add(r.system_id)
                self.run_one(r)
        except BaseException:
            try:
                self.teardown()
            except TeardownError:
                log.exception("teardown after an aborted sweep also failed")
            raise
        self.teardown()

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
        c0 = self._compose(r.system_id, self._write_env(r, env0, "before"))
        c1 = self._compose(r.system_id, self._write_env(r, env1, "after"))
        k6_name = f"cjepa-k6-{r.run_id}"

        started = utcnow()
        status = RunStatus.ok
        notes = ""
        before = after = None
        k6 = None
        teardown_error: TeardownError | None = None
        # Another system's project still holds the host ports: stop it first. If that
        # fails, TeardownError stops the sweep before anything else is started.
        if self._active is not None and self._active.system_id != r.system_id:
            self.teardown()
        try:
            if p.reset:
                c0.run("down", "-v", "--remove-orphans")
            self._active = c0
            c0.run("up", "-d", "--wait")
            wl = r.workload
            # Ramp/spike stages follow the nominal profile; the margin is only a final hold.
            profile_s = int(p.warmup_s + 2 * p.window_s + p.settle_s)
            k6 = c0.run(
                "run", "--rm", "--name", k6_name, "-v", f"{run_dir.resolve()}:/out",
                "-e", f"FAMILY={wl.family.value}", "-e", f"RPS={wl.rps}",
                "-e", f"PROFILE_S={profile_s}",
                "-e", f"DURATION_S={profile_s + K6_MAX_EXTRA_S}",
                "-e", f"READ_RATIO={wl.read_ratio}",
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
            ids0 = c0.container_ids()
            for comp in sorted(touched):
                c1.run("up", "-d", "--no-deps", "--force-recreate", "--wait", comp)
            extra_recreated = also_recreated(ids0, c1.container_ids(), set(touched)) if touched else []

            self._sleep(p.settle_s)
            a0 = utcnow()
            self._sleep(p.window_s)
            a1 = utcnow()

            # Load stays on through a1; stop it now (SIGINT lets k6 flush its CSV).
            _exec([container_cli(), "kill", "--signal", "SIGINT", k6_name], self.commands, self.dry_run, check=False)
            if k6 is not None:
                _, err = k6.communicate(timeout=120)
                if k6.returncode not in K6_OK_EXIT_CODES:
                    raise RuntimeError(f"k6 failed ({k6.returncode}): {err.decode()[-500:]}")
            if self.dry_run:
                return None

            csv = run_dir / "k6.csv.gz"
            gaps = [w for w, (t0, t1) in {"before": (b0, b1), "after": (a0, a1)}.items()
                    if not k6_coverage_ok(csv, t0, t1, max_gap_s=p.step_s)]
            before = collect_state(self.prom, system, b0, b1, p.step_s, k6_window_metrics(csv, b0, b1))
            after = collect_state(self.prom, system, a0, a1, p.step_s, k6_window_metrics(csv, a0, a1))
            rec_missing = _missing_entry_metrics(system, before, after)
            stale = []
            for w, (t0, t1) in {"before": (b0, b1), "after": (a0, a1)}.items():
                n_bad, n = k6_stale_address_errors(csv, t0, t1)
                if n and n_bad / n > MAX_STALE_ADDRESS_FRAC:
                    stale.append(f"{w} {n_bad}/{n}")
            if gaps or rec_missing or stale:
                status = RunStatus.incomplete
                notes = "; ".join(
                    ([f"load not covering {', '.join(gaps)} window"] if gaps else [])
                    + ([f"missing {', '.join(rec_missing)}"] if rec_missing else [])
                    + ([f"k6 dns/dial-timeout errors ({', '.join(stale)})"] if stale else [])
                )
            else:
                rps = next((cs.series.get(M.RPS) for cs in before.components
                            if cs.component == system.entrypoint), None)
                if rps:
                    arr = np.asarray([np.nan if v is None else v for v in rps], dtype=float)
                    cv = float(np.nanstd(arr) / max(np.nanmean(arr), 1e-9))
                    if cv > MAX_BEFORE_RPS_CV and wl.family.value in ("steady", "read_heavy", "write_heavy"):
                        status, notes = RunStatus.unstable, f"before-window rps cv={cv:.2f}"
        except Exception as e:  # keep a row for bookkeeping; excluded from training
            log.exception("run %s failed", r.run_id)
            _exec([container_cli(), "rm", "-f", k6_name], self.commands, self.dry_run, check=False)
            try:
                self.teardown()  # leave no project holding ports after a failure
            except TeardownError as te:
                teardown_error = te
            if self.dry_run:
                raise
            status, notes = RunStatus.failed, f"{type(e).__name__}: {e}"[:500]
            before = after = None
        else:
            notes = "; ".join(filter(None, [notes, recreation_note(extra_recreated)]))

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
        self._write_record(rec)
        if teardown_error is not None:
            raise teardown_error
        return rec


def _missing_entry_metrics(system, before, after) -> list[str]:
    from cjepa.data.features import TARGETS

    return [f"{side}:{m}" for side, st in (("before", before), ("after", after))
            for m, _ in TARGETS if not st.has(system.entrypoint, m)]


def run_duration(p: Protocol) -> timedelta:
    return timedelta(seconds=p.warmup_s + 2 * p.window_s + p.settle_s)
