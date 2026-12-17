from collections import Counter

from cjepa.lab.systems import load_system
from cjepa.runner.execute import Executor
from cjepa.runner.sweep import plan_sweep
from tests.conftest import posix_cmds


def test_plan_follows_protocol(tiny_spec):
    runs = plan_sweep(tiny_spec)
    # repeats share a group
    sizes = Counter(r.group_id for r in runs)
    assert all(n % tiny_spec.repeats == 0 for n in sizes.values())
    # controls exist for every system
    assert {r.system_id for r in runs if r.is_control} == set(tiny_spec.systems)
    # order is randomized (systems interleaved) and deterministic
    assert [r.run_id for r in runs] == [r.run_id for r in plan_sweep(tiny_spec)]
    assert len({r.system_id for r in runs[:6]}) > 1
    assert [r.order_idx for r in runs] == list(range(len(runs)))
    assert len({r.run_id for r in runs}) == len(runs)


def test_no_intervention_sets_the_baseline_value(tiny_spec):
    for r in plan_sweep(tiny_spec):
        for iv in r.interventions:
            if iv.type != "none":
                assert str(iv.before) != str(iv.after)
                comp = load_system(r.system_id).component(iv.target.component)
                assert iv.parameter in comp.config or iv.parameter in ("cpus", "mem_mb", "replicas")


def test_composite_interventions_planned(tiny_spec):
    assert any(len(r.interventions) > 1 for r in plan_sweep(tiny_spec))


def test_executor_dry_run_commands(tiny_spec, tmp_path):
    run = next(r for r in plan_sweep(tiny_spec) if r.system_id == "shop" and not r.is_control)
    ex = Executor(tiny_spec, tmp_path, dry_run=True)
    from cjepa.runner import execute

    captured = []
    orig = execute.Compose.run

    def spy(self, *args, **kw):
        out = orig(self, *args, **kw)
        captured[:] = self.commands
        return out

    execute.Compose.run = spy
    try:
        ex.run_one(run)
    finally:
        execute.Compose.run = orig
    joined = "\n".join(posix_cmds(captured))
    assert "down -v" in joined and "up -d --wait" in joined
    for comp in {iv.target.component for iv in run.interventions}:
        assert f"--force-recreate --wait {comp}" in joined
    assert (tmp_path / "runs" / run.run_id / "after.env").exists()
