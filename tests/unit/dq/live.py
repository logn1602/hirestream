"""Hand-made tables published as live versions, the only place checks read (ADR-0024), and the
run records the run-record checks read (ADR-0031)."""

from collections.abc import Mapping, Sequence
from datetime import date, datetime
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql.types import (
    BooleanType,
    DataType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructType,
    TimestampType,
)

from hirestream.dq import tables
from hirestream.transforms.common import ats, manifest, versions
from hirestream.transforms.common.lake import Lake

Rows = Sequence[Mapping[str, Any]]
AS_OF_TEXT = "2025-03-11T00:00:00Z"
_DEFAULTS: Mapping[type[DataType], Any] = {
    StringType: "x",
    IntegerType: 0,
    LongType: 0,
    DoubleType: 0.0,
    BooleanType: False,
    DateType: date(2025, 1, 1),
    TimestampType: datetime(2025, 1, 1),
}


def frame(lake: Lake, schema: StructType, rows: Rows) -> DataFrame:
    """`rows` in `schema`: a column a row leaves out is null, or a placeholder if it can't be."""
    names = set(schema.fieldNames())
    for row in rows:
        assert set(row) <= names, f"no such column: {sorted(set(row) - names)}"
    data = [
        tuple(
            row[f.name] if f.name in row else (None if f.nullable else _DEFAULTS[type(f.dataType)])
            for f in schema.fields
        )
        for row in rows
    ]
    return lake.spark.createDataFrame(data, schema)


def publish(lake: Lake, found: Mapping[str, Rows], version: str = "t1") -> None:
    """Write each table's rows into `version` and make it live. Tables that share a pointer
    (the five ATS tables) must be published together, as silver writes them."""
    pointers: dict[str, None] = {}
    for name, rows in found.items():
        pointer, root, schema = tables.location(lake, name)
        frame(lake, schema, rows).write.parquet(lake.paths.uri(versions.Version(version).key(root)))
        pointers[pointer] = None
    for pointer in pointers:
        current = versions.live(lake, pointer)
        versions.publish(lake, pointer, versions.Version(version), replacing=current)


def run_record(
    lake: Lake,
    source: str,
    run_id: str,
    counts: Mapping[str, Any],
    version: str = "t1",
    **more: Any,
) -> None:
    """A silver run's record in `version` of the source's manifest, as silver commits it: the
    fields the run-record checks read (ADR-0031)."""
    folder = versions.Version(version).key(manifest.manifest_root(lake, source))
    record = {"run_id": run_id, "source": source, "mode": "incremental", "as_of": AS_OF_TEXT}
    lake.write_new_json(f"{folder}/{run_id}.json", {**record, "counts": dict(counts), **more})


def extract(
    lake: Lake, at: datetime, mode: ats.ExtractMode, tables_: Mapping[str, tuple[int, Any]]
) -> str:
    """An ATS extract's commit record: each table's (rows, watermark), the watermark a datetime
    or an id. Returns the extract's id."""
    entries = {
        name: ats.TableExtract(rows, None, watermark, None)
        for name, (rows, watermark) in tables_.items()
    }
    record = ats.ExtractRecord(
        at, f"x-{ats.extract_id(at)}", mode, {n: 1 for n in tables_}, entries
    )
    lake.write_new_json(ats.record_key(at), record.to_json())
    return ats.extract_id(at)
