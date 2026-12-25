"""A gate's attempt written with pyarrow the way the gate writes it (ADR-0030): its results as
Parquet, and the record that makes the attempt complete."""

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from hirestream.dq.spec import RESULT_SCHEMA
from hirestream.warehouse.gold_files import ARROW

SCHEMA = pa.schema(
    [pa.field(f.name, ARROW[f.dataType.simpleString()], f.nullable) for f in RESULT_SCHEMA.fields]
)


def write_attempt(
    root: Path, run_id: str, layer: str, attempt: str, results: Sequence[Mapping[str, Any]]
) -> None:
    """Write `results` (a check id each, and what isn't a plain pass) as the run's `attempt` at
    its `layer` gate."""
    where = f"ops/dq_results/{run_id}/{layer}/{attempt}"
    rows = [
        {
            "run_id": run_id,
            "layer": layer,
            "table": "silver.jobboard_events",
            "status": "pass",
            "executed_at": datetime(2025, 3, 2, 1, 2, 3, 456789, tzinfo=UTC),
            **result,
        }
        for result in results
    ]
    (root / where).mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist(rows, SCHEMA), root / where / "part-0.parquet")
    record = root / "state" / "dq_runs" / run_id / layer / f"{attempt}.json"
    record.parent.mkdir(parents=True, exist_ok=True)
    record.write_text(json.dumps({"results": where}))
