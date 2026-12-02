"""Gold tables written with pyarrow the way gold writes them (ADR-0024, ADR-0029): a version
folder, partition folders without the partition column, and the pointer that makes it live."""

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from hirestream.transforms import gold
from hirestream.warehouse import gold_files

Rows = Sequence[Mapping[str, Any]]
_DEFAULTS: Mapping[str, Any] = {
    "string": "x",
    "bigint": 0,
    "int": 0,
    "boolean": False,
    "date": date(2025, 1, 1),
    "double": 0.0,
    "timestamp": datetime(2025, 1, 1, tzinfo=UTC),
}


def full(table: str, rows: Rows) -> list[dict[str, Any]]:
    """`rows` with every column: a left-out one is null, or a placeholder if it can't be."""
    fields = gold.TABLES[table].schema.fields
    names = {f.name for f in fields}
    out = []
    for row in rows:
        assert set(row) <= names, f"no such column: {sorted(set(row) - names)}"
        out.append(
            {
                f.name: row.get(
                    f.name, None if f.nullable else _DEFAULTS[f.dataType.simpleString()]
                )
                for f in fields
            }
        )
    return out


def write_gold(root: Path, table: str, version: str, rows: Rows, file: str = "part-0") -> None:
    """Write `rows` as `version` of `table` and make it live."""
    schema = gold_files.arrow_schema(table)
    folder = root / "gold" / table / f"_v_{version}"
    by = gold.TABLES[table].partition_by
    complete = full(table, rows)
    if by is None:
        folder.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(complete, schema), folder / f"{file}.parquet")
    else:
        rest = pa.schema([f for f in schema if f.name != by])
        groups: dict[Any, list[dict[str, Any]]] = {}
        for row in complete:
            groups.setdefault(row[by], []).append({k: v for k, v in row.items() if k != by})
        for value, group in groups.items():
            part = folder / f"{by}={value}"
            part.mkdir(parents=True, exist_ok=True)
            pq.write_table(pa.Table.from_pylist(group, rest), part / f"{file}.parquet")
    pointer = root / "state" / "current" / "gold" / f"{table}.json"
    pointer.parent.mkdir(parents=True, exist_ok=True)
    pointer.write_text(
        json.dumps({"source": f"gold/{table}", "version": version, "previous": None})
    )
