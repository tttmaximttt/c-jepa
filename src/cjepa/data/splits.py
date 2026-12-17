"""Leakage-safe evaluation splits.

The unit of leakage is the *experiment group* (all repeats of one planned run share a
``group_id``). Telemetry windows are never split: one record is one sample. Every split
below keeps each group entirely on one side, and ``assert_no_leakage`` checks it.

Splits:
* ``group_split``          random by group (sanity only; optimistic)
* ``leave_one_system_out`` pretrain on two systems, test on the third
* ``calibration_splits``   leave-one-system-out plus k calibration runs from the held-out
                           system, for the sample-efficiency curve
* ``workload_split``       hold out workload families
* ``compositional_split``  train on single interventions, test on unseen combinations
* ``value_range_split``    hold out extreme values of one knob (extrapolation)
"""

from __future__ import annotations

import random
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass, field

from cjepa.data.features import missing_required
from cjepa.schema.experiment import ExperimentRecord, RunStatus

DEFAULT_BUDGETS = (0, 5, 10, 25, 50, 100, 250)


@dataclass
class Split:
    name: str
    train: list[int]
    test: list[int]
    calib: list[int] = field(default_factory=list)  # target-system runs available for adaptation
    meta: dict = field(default_factory=dict)


def usable(records: Sequence[ExperimentRecord]) -> list[int]:
    """Runs that can be labeled: status ok, both windows present, and every target
    metric observed at the entrypoint in both windows. Applied before any split."""
    return [
        i for i, r in enumerate(records)
        if r.status == RunStatus.ok and r.before and r.after and not missing_required(r)
    ]


def _groups(records: Sequence[ExperimentRecord], idx: Sequence[int]) -> dict[str, list[int]]:
    g: dict[str, list[int]] = defaultdict(list)
    for i in idx:
        g[records[i].group_id].append(i)
    return dict(g)


def assert_no_leakage(records: Sequence[ExperimentRecord], split: Split) -> None:
    sides = {"train": split.train, "calib": split.calib, "test": split.test}
    seen: dict[str, str] = {}
    for side, idx in sides.items():
        for i in idx:
            gid = records[i].group_id
            if gid in seen and seen[gid] != side:
                raise AssertionError(f"{split.name}: group {gid} in both {seen[gid]} and {side}")
            seen[gid] = side


def group_split(records, test_frac: float = 0.2, seed: int = 0) -> Split:
    groups = _groups(records, usable(records))
    keys = sorted(groups)
    random.Random(seed).shuffle(keys)
    n_test = max(1, int(len(keys) * test_frac))
    test = [i for k in keys[:n_test] for i in groups[k]]
    train = [i for k in keys[n_test:] for i in groups[k]]
    return Split(f"group_random_s{seed}", train, test)


def leave_one_system_out(records, held_out: str) -> Split:
    idx = usable(records)
    train = [i for i in idx if records[i].system_id != held_out]
    test = [i for i in idx if records[i].system_id == held_out]
    return Split(f"loso_{held_out}", train, test, meta={"held_out": held_out})


def calibration_splits(
    records,
    held_out: str,
    budgets: Sequence[int] = DEFAULT_BUDGETS,
    seed: int = 0,
    test_frac: float = 0.4,
) -> list[Split]:
    """One split per budget k. The test set is fixed across budgets (so the curve is
    comparable); calibration runs are drawn from the remaining held-out groups, with
    nested sets (the k=10 set contains the k=5 set). Budgets larger than the pool are
    skipped. Controls in the held-out system count as calibration runs too."""
    base = leave_one_system_out(records, held_out)
    groups = _groups(records, base.test)
    if not groups or not base.train:
        return []  # nothing to test on, or nothing to pretrain on
    keys = sorted(groups)
    rng = random.Random(seed)
    rng.shuffle(keys)
    n_test = max(1, int(len(keys) * test_frac))
    test = [i for k in keys[:n_test] for i in groups[k]]
    pool_runs = [i for k in keys[n_test:] for i in groups[k]]
    rng.shuffle(pool_runs)
    out = []
    for k in budgets:
        if k > len(pool_runs):
            continue
        out.append(
            Split(
                f"calib_{held_out}_k{k}_s{seed}",
                train=list(base.train),
                calib=pool_runs[:k],
                test=test,
                meta={"held_out": held_out, "budget": k, "seed": seed},
            )
        )
    return out


def workload_split(records, test_families: Sequence[str]) -> Split:
    idx = usable(records)
    fam = set(test_families)
    test = [i for i in idx if records[i].workload.family.value in fam]
    train = [i for i in idx if records[i].workload.family.value not in fam]
    return Split(f"workload_{'+'.join(sorted(fam))}", train, test)


def compositional_split(records) -> Split:
    """Train on controls and single interventions; test on composite interventions whose
    every individual change was seen in training (in the same system)."""
    idx = usable(records)
    singles = {(records[i].system_id, records[i].intervention_keys[0])
               for i in idx if len(records[i].intervention_keys) == 1}
    train, test = [], []
    for i in idx:
        keys = records[i].intervention_keys
        if len(keys) <= 1:
            train.append(i)
        elif all((records[i].system_id, k) in singles for k in keys):
            test.append(i)
    return Split("compositional", train, test)


def value_range_split(records, parameter: str, held_out_values: Sequence) -> Split:
    """Test on runs that set ``parameter`` to one of ``held_out_values``."""
    held = {str(v) for v in held_out_values}
    idx = usable(records)
    train, test = [], []
    for i in idx:
        hit = any(iv.parameter == parameter and str(iv.after) in held for iv in records[i].interventions)
        (test if hit else train).append(i)
    return Split(f"range_{parameter}", train, test)
