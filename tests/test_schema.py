import pytest
from pydantic import ValidationError

from cjepa.schema import (
    CodeChange,
    ConfigurationChange,
    NoChange,
    ResourceChange,
    Target,
    TopologyChange,
    parse_intervention,
)
from cjepa.schema.parquet import read_records, write_records


def test_intervention_dispatch_on_type():
    iv = parse_intervention({
        "type": "configuration",
        "target": {"component": "payment-service", "resource": "database_pool"},
        "operation": "update",
        "parameter": "max_connections",
        "before": 20,
        "after": 50,
        "scope": "component",
        "timestamp": "2026-12-14T12:00:00Z",
    })
    assert isinstance(iv, ConfigurationChange)
    assert iv.key == "configuration:payment-service.database_pool.max_connections"
    assert iv.numeric_before_after() == (20.0, 50.0)


@pytest.mark.parametrize("cls", [NoChange, ResourceChange, TopologyChange, CodeChange])
def test_every_subtype_round_trips(cls):
    iv = cls(target=Target(component="api"), parameter="p", before=1, after=2)
    again = parse_intervention(iv.model_dump_json())
    assert type(again) is cls and again == iv


def test_code_change_keeps_raw_diff():
    iv = CodeChange(target=Target(component="orders"), diff="--- a\n+++ b\n", structured={"adds_query": True})
    assert parse_intervention(iv.model_dump(mode="json")).diff.startswith("--- a")


def test_unknown_fields_rejected():
    with pytest.raises(ValidationError):
        parse_intervention({"type": "configuration", "target": {"component": "x"}, "bogus": 1})


def test_parquet_round_trip(tiny_records, tmp_path):
    path = tmp_path / "r.parquet"
    write_records(tiny_records, path)
    back = read_records(path)
    assert len(back) == len(tiny_records)
    for a, b in zip(tiny_records, back):
        assert a.model_dump() == b.model_dump()


def test_controls_are_flagged(tiny_records):
    controls = [r for r in tiny_records if r.is_control]
    assert controls and all(r.intervention_keys == [] for r in controls)
