"""Parquet storage for ExperimentRecords.

Layout (schema v1): flat scalar columns for filtering and splitting, plus JSON columns
for the nested parts (topology, states, interventions). The JSON columns round-trip
exactly through pydantic; the flat columns are denormalized copies for fast queries.
"""

from __future__ import annotations

import json
import os
import tempfile
from collections.abc import Iterable
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from cjepa.schema.experiment import ExperimentRecord

INTERVENTION_STRUCT = pa.struct(
    [
        ("type", pa.string()),
        ("component", pa.string()),
        ("resource", pa.string()),
        ("parameter", pa.string()),
        ("operation", pa.string()),
        ("before", pa.string()),
        ("after", pa.string()),
        ("before_num", pa.float64()),
        ("after_num", pa.float64()),
        ("key", pa.string()),
    ]
)

ARROW_SCHEMA = pa.schema(
    [
        ("schema_version", pa.int32()),
        ("run_id", pa.string()),
        ("group_id", pa.string()),
        ("sweep_id", pa.string()),
        ("system_id", pa.string()),
        ("topology_hash", pa.string()),
        ("workload_family", pa.string()),
        ("workload_rps", pa.float64()),
        ("is_control", pa.bool_()),
        ("intervention_keys", pa.list_(pa.string())),
        ("interventions", pa.list_(INTERVENTION_STRUCT)),
        ("repeat_idx", pa.int32()),
        ("order_idx", pa.int32()),
        ("seed", pa.int64()),
        ("status", pa.string()),
        ("started_at", pa.timestamp("us", tz="UTC")),
        ("finished_at", pa.timestamp("us", tz="UTC")),
        ("host", pa.string()),
        ("lab_git_sha", pa.string()),
        ("notes", pa.string()),
        # Exact nested payloads.
        ("system_json", pa.string()),
        ("workload_json", pa.string()),
        ("protocol_json", pa.string()),
        ("interventions_json", pa.string()),
        ("before_json", pa.string()),
        ("after_json", pa.string()),
    ]
)


def _s(v) -> str | None:
    return None if v is None else str(v)


def record_to_row(r: ExperimentRecord) -> dict:
    ivs = []
    for i in r.interventions:
        b, a = i.numeric_before_after()
        ivs.append(
            {
                "type": i.type,
                "component": i.target.component,
                "resource": i.target.resource,
                "parameter": i.parameter,
                "operation": i.operation.value,
                "before": _s(i.before),
                "after": _s(i.after),
                "before_num": b,
                "after_num": a,
                "key": i.key,
            }
        )
    return {
        "schema_version": r.schema_version,
        "run_id": r.run_id,
        "group_id": r.group_id,
        "sweep_id": r.sweep_id,
        "system_id": r.system_id,
        "topology_hash": r.system.topology_hash,
        "workload_family": r.workload.family.value,
        "workload_rps": r.workload.rps,
        "is_control": r.is_control,
        "intervention_keys": r.intervention_keys,
        "interventions": ivs,
        "repeat_idx": r.repeat_idx,
        "order_idx": r.order_idx,
        "seed": r.seed,
        "status": r.status.value,
        "started_at": r.started_at,
        "finished_at": r.finished_at,
        "host": r.host,
        "lab_git_sha": r.lab_git_sha,
        "notes": r.notes,
        "system_json": r.system.model_dump_json(),
        "workload_json": r.workload.model_dump_json(),
        "protocol_json": r.protocol.model_dump_json(),
        "interventions_json": json.dumps([i.model_dump(mode="json") for i in r.interventions]),
        "before_json": r.before.model_dump_json() if r.before else None,
        "after_json": r.after.model_dump_json() if r.after else None,
    }


def row_to_record(row: dict) -> ExperimentRecord:
    return ExperimentRecord.model_validate(
        {
            "schema_version": row["schema_version"],
            "run_id": row["run_id"],
            "group_id": row["group_id"],
            "sweep_id": row["sweep_id"],
            "system": json.loads(row["system_json"]),
            "workload": json.loads(row["workload_json"]),
            "protocol": json.loads(row["protocol_json"]),
            "interventions": json.loads(row["interventions_json"]),
            "repeat_idx": row["repeat_idx"],
            "order_idx": row["order_idx"],
            "seed": row["seed"],
            "before": json.loads(row["before_json"]) if row["before_json"] else None,
            "after": json.loads(row["after_json"]) if row["after_json"] else None,
            "status": row["status"],
            "started_at": row["started_at"],
            "finished_at": row["finished_at"],
            "host": row["host"],
            "lab_git_sha": row["lab_git_sha"],
            "notes": row["notes"],
        }
    )


def to_table(records: Iterable[ExperimentRecord]) -> pa.Table:
    return pa.Table.from_pylist([record_to_row(r) for r in records], schema=ARROW_SCHEMA)


def write_records(records: Iterable[ExperimentRecord], path: str | Path) -> None:
    """Atomic write. Each call writes its own uniquely named hidden temporary sibling
    (``.<name>.<random>.tmp``, outside the ``*.parquet`` glob), closes it and renames it
    over ``path``. A crash never leaves a truncated file a resumed sweep would mistake
    for a finished run, and concurrent writers to the same path never see or delete each
    other's temporary file: the last rename wins with a complete file."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    os.close(fd)
    tmp = Path(tmp_name)
    try:
        pq.write_table(to_table(records), tmp)  # opens, writes and closes tmp
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            tmp.unlink()


SUPERSEDED_DIR = "superseded"


def read_records(path: str | Path) -> list[ExperimentRecord]:
    """Read one file or every ``*.parquet`` under a directory, except old records kept
    under a ``superseded/`` folder (``sweep run --rerun`` moves replaced runs there)."""
    path = Path(path)
    if path.is_dir():
        files = sorted(f for f in path.rglob("*.parquet")
                       if SUPERSEDED_DIR not in f.relative_to(path).parts)
    else:
        files = [path]
    out: list[ExperimentRecord] = []
    for f in files:
        out.extend(row_to_record(r) for r in pq.read_table(f, schema=ARROW_SCHEMA).to_pylist())
    return out
