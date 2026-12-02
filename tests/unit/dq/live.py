"""Hand-made tables published as live versions, the only place checks read (ADR-0024)."""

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
from hirestream.transforms.common import versions
from hirestream.transforms.common.lake import Lake

Rows = Sequence[Mapping[str, Any]]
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
