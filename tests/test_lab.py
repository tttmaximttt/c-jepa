import re

import pytest

from cjepa.lab.systems import (
    SYSTEM_IDS,
    apply_interventions,
    baseline_env,
    compose_file,
    load_system,
    render_env,
    system_dir,
)
from cjepa.schema import ConfigurationChange, NoChange, Operation, ResourceChange, Target

VAR = re.compile(r"\$\{([A-Z0-9_]+):\?[^}]*\}")  # required vars only; ${X:-default} are optional


@pytest.mark.parametrize("sid", SYSTEM_IDS)
def test_committed_baseline_env_is_current(sid):
    committed = (system_dir(sid) / "baseline.env").read_text().splitlines()
    committed = "".join(line + "\n" for line in committed if not line.startswith("#"))
    assert committed == render_env(baseline_env(load_system(sid))), "run: cjepa lab env <sid> > baseline.env"


@pytest.mark.parametrize("sid", SYSTEM_IDS)
def test_every_compose_variable_is_defined(sid):
    used = set(VAR.findall(compose_file(sid).read_text()))
    used |= set(VAR.findall((compose_file(sid).parents[2] / "common" / "compose.yml").read_text()))
    missing = used - set(baseline_env(load_system(sid)))
    assert not missing


def test_systems_share_components_but_differ_in_structure():
    specs = [load_system(s) for s in SYSTEM_IDS]
    assert len({s.topology_hash for s in specs}) == 3
    blocks = [{c.block for c in s.components} for s in specs]
    assert set.intersection(*blocks) >= {"cjepa-service", "postgres:16"}


def test_apply_interventions():
    shop = load_system("shop")
    env0 = baseline_env(shop)
    env1, touched = apply_interventions(shop, env0, [
        ConfigurationChange(target=Target(component="orders"), parameter="DB_POOL_SIZE", before=10, after=50),
        ResourceChange(target=Target(component="postgres"), parameter="cpus", before=2.0, after=0.5),
    ])
    assert env1["ORDERS_DB_POOL_SIZE"] == "50" and env1["POSTGRES_CPUS"] == "0.5"
    assert touched == {"orders", "postgres"}
    assert env0["ORDERS_DB_POOL_SIZE"] == "10"


def test_control_touches_component_but_changes_nothing():
    shop = load_system("shop")
    env0 = baseline_env(shop)
    env1, touched = apply_interventions(
        shop, env0, [NoChange(target=Target(component="orders"), operation=Operation.restart)]
    )
    assert env1 == env0 and touched == {"orders"}


def test_unknown_knob_fails_loudly():
    with pytest.raises(ValueError, match="no intervenable knob"):
        apply_interventions(load_system("shop"), {}, [
            ConfigurationChange(target=Target(component="orders"), parameter="NOPE", after=1)
        ])
