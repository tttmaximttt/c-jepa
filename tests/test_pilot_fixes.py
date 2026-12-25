"""Regression tests for problems found in the Windows/Podman pilot (2026-12-17)."""

import gzip
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from cjepa.runner import execute
from cjepa.runner.collect import k6_coverage_ok, k6_stale_address_errors, k6_window_metrics
from cjepa.runner.execute import (
    Compose,
    Executor,
    also_recreated,
    parse_container_ids,
    recreation_note,
)

T0 = datetime(2026, 1, 1, tzinfo=UTC)
T1 = T0 + timedelta(seconds=60)
HEADER = ("metric_name,timestamp,metric_value,check,error,error_code,expected_response,group,"
          "method,name,proto,scenario,service,status,subproto,tls_version,url,extra_tags,metadata")


def _csv(tmp_path: Path, rows: list[tuple[float, int, str]], header: str = HEADER) -> Path:
    """rows: (seconds after T0, http status, error_code). One http_reqs and one
    http_req_duration line per request, like k6 writes."""
    cols = header.split(",")
    lines = [header]
    for dt, status, code in rows:
        ts = int(T0.timestamp() + dt)
        for metric, value in (("http_reqs", 1), ("http_req_duration", 5.0)):
            row = dict.fromkeys(cols, "")
            row.update(metric_name=metric, timestamp=str(ts), metric_value=str(value),
                       status=str(status), error_code=code)
            lines.append(",".join(row[c] for c in cols))
    p = tmp_path / "k6.csv.gz"
    with gzip.open(p, "wt") as f:
        f.write("\n".join(lines) + "\n")
    return p


def test_dial_timeouts_after_recreate_are_counted(tmp_path):
    # The pilot pattern: requests keep flowing (so coverage passes), but many of them
    # fail with dial timeouts against the old container address.
    rows = [(i * 0.5, 200, "") for i in range(120)] + [(i * 0.5, 0, "1211") for i in range(40)]
    csv = _csv(tmp_path, rows)
    assert k6_coverage_ok(csv, T0, T1, max_gap_s=5)
    assert k6_stale_address_errors(csv, T0, T1) == (40, 160)


@pytest.mark.parametrize("code,stale", [("1101", True), ("1100", True), ("1211", True),
                                        ("1212", False), ("1220", False), ("1050", False)])
def test_only_dns_and_dial_timeout_codes_count(tmp_path, code, stale):
    # Refused/reset connections can be a real effect (a crashing service), so they stay in.
    csv = _csv(tmp_path, [(1, 0, code), (2, 200, "")])
    assert k6_stale_address_errors(csv, T0, T1) == (int(stale), 2)


def test_csv_without_error_code_column(tmp_path):
    header = "metric_name,timestamp,metric_value"
    csv = _csv(tmp_path, [(1, 200, "")], header=header)
    assert k6_stale_address_errors(csv, T0, T1) == (0, 1)
    assert k6_window_metrics(csv, T0, T1)


def test_workload_disables_k6_dns_cache():
    src = (Path(__file__).parents[1] / "lab" / "load" / "workload.js").read_text()
    assert 'dns: { ttl: "0"' in src


@pytest.mark.parametrize("sep", ["-", "_"])  # docker compose, podman-compose
def test_parse_container_ids(sep):
    out = (f"aaa shop{sep}api{sep}1\nbbb shop{sep}orders{sep}1\nccc shop{sep}postgres{sep}1\n"
           f"ddd catalog{sep}api{sep}1\neee cjepa-k6-x\n")
    assert parse_container_ids(out, "shop") == {"api": "aaa", "orders": "bbb", "postgres": "ccc"}


def test_also_recreated_names_untouched_services_with_new_containers():
    before = {"api": "a1", "orders": "o1", "postgres": "p1", "prometheus": "m1"}
    after = {"api": "a2", "orders": "o2", "postgres": "p2", "prometheus": "m1"}
    assert also_recreated(before, after, {"postgres"}) == ["api", "orders"]
    assert also_recreated(before, dict(before, postgres="p2"), {"postgres"}) == []


def test_also_recreated_needs_both_snapshots():
    # Review: an empty or failed second snapshot must not report every service.
    before = {"api": "a1", "orders": "o1", "postgres": "p1"}
    assert also_recreated(before, {"postgres": "p2"}, {"postgres"}) == []  # missing != recreated
    assert also_recreated(before, None, {"postgres"}) is None
    assert also_recreated(None, before, {"postgres"}) is None
    assert recreation_note(None) == "recreation check unavailable"
    assert recreation_note([]) == ""
    assert recreation_note(["api"]) == "also recreated: api"


def test_failed_ps_gives_no_snapshot(tmp_path, monkeypatch):
    class Failed:
        returncode, stdout = 125, ""

    monkeypatch.setattr(execute.subprocess, "run", lambda *a, **k: Failed())
    assert Compose("shop", tmp_path / "x.env").container_ids() is None


def test_rerun_supersedes_old_record(tiny_spec, tiny_records, tmp_path):
    from cjepa.schema.parquet import write_records

    rec = tiny_records[0]
    write_records([rec], tmp_path / "records" / f"{rec.run_id}.parquet")
    ex = Executor(tiny_spec, tmp_path)
    assert rec.run_id in ex.done_run_ids()
    ex.supersede(rec.run_id)
    assert rec.run_id in ex.done_run_ids()  # active until the replacement is written
    assert len(list((tmp_path / "records" / "superseded").glob(f"{rec.run_id}.*.parquet"))) == 1


def test_cli_rerun_selects_only_named_runs(tiny_spec, tmp_path, monkeypatch):
    from cjepa import cli
    from cjepa.runner import execute as ex_mod
    from cjepa.runner.sweep import plan_sweep

    seen = {}

    class Spy(ex_mod.Executor):
        def run_all(self, runs, rerun=frozenset()):
            seen["runs"], seen["rerun"] = [r.run_id for r in runs], rerun

    monkeypatch.setattr(ex_mod, "Executor", Spy)
    spec = str(Path(__file__).parent / "fixtures" / "tiny-sweep.yaml")
    ids = [r.run_id for r in plan_sweep(tiny_spec)][2:4]
    cli.main(["sweep", "run", spec, "--out", str(tmp_path), "--dry-run", "--rerun", *ids])
    assert sorted(seen["runs"]) == sorted(ids) and seen["rerun"] == frozenset(ids)
    with pytest.raises(SystemExit):
        cli.main(["sweep", "run", spec, "--out", str(tmp_path), "--dry-run", "--rerun", "nope"])


@pytest.mark.parametrize("sid", ["shop", "events", "catalog"])
def test_container_ids_use_the_compose_project_name(sid, tmp_path, monkeypatch):
    # The project is the compose file's `name:` (cjepa-<system>), not the system id.
    # Matching on the system id found nothing, so "also recreated" never fired.
    ps = f"aaa cjepa-{sid}_api_1\nbbb cjepa-{sid}_postgres_1\nccc {sid}_stray_1\n"

    class Done:
        returncode, stdout = 0, ps

    monkeypatch.setattr(execute.subprocess, "run", lambda *a, **k: Done())
    ids = Compose(sid, tmp_path / "x.env").container_ids()
    assert ids == {"api": "aaa", "postgres": "bbb"}


def test_read_records_skips_superseded(tiny_spec, tiny_records, tmp_path):
    from cjepa.schema.parquet import read_records, write_records

    a, b = tiny_records[0], tiny_records[1]
    write_records([a], tmp_path / "records" / f"{a.run_id}.parquet")
    write_records([b], tmp_path / "records" / f"{b.run_id}.parquet")
    Executor(tiny_spec, tmp_path).supersede(b.run_id)
    write_records([b], tmp_path / "records" / f"{b.run_id}.parquet")
    got = read_records(tmp_path / "records")
    assert sorted(r.run_id for r in got) == sorted([a.run_id, b.run_id])
    # A superseded file can still be read on its own.
    old = next((tmp_path / "records" / "superseded").glob("*.parquet"))
    assert read_records(old)[0].run_id == b.run_id


def _plan_with_records(tiny_spec, tiny_records, tmp_path, n=2):
    from cjepa.runner.sweep import plan_sweep
    from cjepa.schema.parquet import write_records

    runs = plan_sweep(tiny_spec)[:n]
    recs = [tiny_records[i].model_copy(update={"run_id": r.run_id}) for i, r in enumerate(runs)]
    for rec in recs:
        write_records([rec], tmp_path / "records" / f"{rec.run_id}.parquet")
    return runs, recs


def _superseded(tmp_path):
    return sorted(f.name.split(".")[0] for f in (tmp_path / "records" / "superseded").glob("*.parquet"))


def test_rerun_with_limit_leaves_unselected_record_active(tiny_spec, tiny_records, tmp_path, monkeypatch):
    # Review: `--rerun A B --limit 1` archived B too, so a resume would run it again.
    from cjepa.schema.parquet import read_records

    (a, b), (rec_a, _) = _plan_with_records(tiny_spec, tiny_records, tmp_path)
    ex = Executor(tiny_spec, tmp_path)
    monkeypatch.setattr(ex, "_compose", lambda *a_, **k: type("C", (), {"run": lambda *x, **y: None})())
    monkeypatch.setattr(ex, "run_one", lambda r: ex._write_record(rec_a.model_copy(update={"notes": "new"})))
    ex.run_all([a], rerun=frozenset({a.run_id, b.run_id}))
    assert _superseded(tmp_path) == [a.run_id]
    active = {r.run_id: r for r in read_records(tmp_path / "records")}
    assert set(active) == {a.run_id, b.run_id} and active[a.run_id].notes == "new"
    assert b.run_id in ex.done_run_ids()


def test_aborted_rerun_archives_nothing(tiny_spec, tiny_records, tmp_path, monkeypatch):
    # Review: a build failure must not remove the queued records from the dataset.
    (a, b), _ = _plan_with_records(tiny_spec, tiny_records, tmp_path)
    ex = Executor(tiny_spec, tmp_path)

    def boom(*a_, **k):
        raise RuntimeError("build failed")

    monkeypatch.setattr(ex, "_compose", lambda *a_, **k: type("C", (), {"run": boom})())
    with pytest.raises(RuntimeError):
        ex.run_all([a, b], rerun=frozenset({a.run_id, b.run_id}))
    assert _superseded(tmp_path) == []
    assert ex.done_run_ids() == {a.run_id, b.run_id}


@pytest.mark.parametrize("fail_at", ["write", "archive"])
def test_failed_rerun_write_keeps_old_record_active(fail_at, tiny_spec, tiny_records, tmp_path,
                                                    monkeypatch):
    # Review: the old record was moved away before its replacement was written, so a full
    # disk dropped it from the dataset and made resume run it again.
    from cjepa.schema import parquet

    (a, _), (rec_a, _) = _plan_with_records(tiny_spec, tiny_records, tmp_path)
    before = parquet.read_records(tmp_path / "records")
    ex = Executor(tiny_spec, tmp_path)
    ex._rerun = frozenset({a.run_id})

    def full_disk(src, dst, *a_, **k):
        Path(dst).write_bytes(b"partial")
        raise OSError("no space left on device")

    if fail_at == "write":
        monkeypatch.setattr(parquet.pq, "write_table", lambda table, dst: full_disk(table, dst))
    else:
        monkeypatch.setattr(execute.shutil, "copy2", full_disk)
    with pytest.raises(OSError, match="no space"):
        ex._write_record(rec_a.model_copy(update={"notes": "new"}))
    assert parquet.read_records(tmp_path / "records") == before
    assert a.run_id in ex.done_run_ids()
    assert _superseded(tmp_path) == []


def test_dry_run_rerun_previews_commands_without_moving(tiny_spec, tiny_records, tmp_path):
    # Review: `--dry-run --rerun A` skipped A because its record was still "done".
    (a, _), _ = _plan_with_records(tiny_spec, tiny_records, tmp_path, n=2)
    ex = Executor(tiny_spec, tmp_path, dry_run=True)
    ex.run_all([a], rerun=frozenset({a.run_id}))
    assert any("k6" in c and a.run_id in c for c in ex.commands)
    assert _superseded(tmp_path) == []
    assert (tmp_path / "records" / f"{a.run_id}.parquet").exists()
