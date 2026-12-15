import pytest

from cjepa.data.splits import (
    assert_no_leakage,
    calibration_splits,
    compositional_split,
    group_split,
    leave_one_system_out,
    value_range_split,
    workload_split,
)


def test_all_splits_are_leakage_free(tiny_records):
    splits = [
        group_split(tiny_records),
        leave_one_system_out(tiny_records, "catalog"),
        workload_split(tiny_records, ["write_heavy"]),
        compositional_split(tiny_records),
        value_range_split(tiny_records, "DB_POOL_SIZE", [50]),
        *calibration_splits(tiny_records, "events", budgets=(0, 5, 10)),
    ]
    for s in splits:
        assert s.test, s.name
        assert_no_leakage(tiny_records, s)


def test_leakage_detector_fires(tiny_records):
    s = group_split(tiny_records)
    s.test.append(s.train[0])
    with pytest.raises(AssertionError):
        assert_no_leakage(tiny_records, s)


def test_loso_holds_out_whole_system(tiny_records):
    s = leave_one_system_out(tiny_records, "shop")
    assert all(tiny_records[i].system_id != "shop" for i in s.train)
    assert all(tiny_records[i].system_id == "shop" for i in s.test)


def test_calibration_sets_nested_and_test_fixed(tiny_records):
    splits = calibration_splits(tiny_records, "catalog", budgets=(0, 5, 10), seed=3)
    assert [s.meta["budget"] for s in splits] == [0, 5, 10]
    assert all(s.test == splits[0].test for s in splits)
    assert set(splits[1].calib) <= set(splits[2].calib)
    for s in splits:
        assert all(tiny_records[i].system_id == "catalog" for i in s.calib)


def test_compositional_test_has_only_seen_parts(tiny_records):
    s = compositional_split(tiny_records)
    seen = {(tiny_records[i].system_id, k) for i in s.train for k in tiny_records[i].intervention_keys}
    for i in s.test:
        r = tiny_records[i]
        assert len(r.intervention_keys) > 1
        assert all((r.system_id, k) in seen for k in r.intervention_keys)
