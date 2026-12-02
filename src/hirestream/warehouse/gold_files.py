"""The gold side of a load (SPEC §11, ADR-0032): each table's live version, found through its
pointer (ADR-0024) and read from local files with pyarrow.

- A table's **partitions** are what a load reloads one at a time: each `<column>=<value>` folder
  of a partitioned table, or the whole table as the partition ''. A partition's **fingerprint**
  is the names and sizes of its files: gold rewrites a partition as new files, so a changed
  fingerprint means changed rows. Row counts come from the files' footers, without reading rows.
- **Batches** are read in the gold schema's column order, as CSV for Postgres's `COPY`: every
  value quoted and a null left empty, so an empty string and a null stay apart.
- A **checksum** is, per column, its non-null values and a sum that a coercion would change: a
  string's length, an integer itself (a bigint's low 20 bits, so it can't overflow), a date's
  days, a timestamp's low 30 bits of microseconds, a boolean's trues, a double itself.
"""

from __future__ import annotations

import hashlib
import io
import json
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pcsv
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from hirestream.transforms import gold
from hirestream.transforms.common import versions
from hirestream.transforms.common.lake import LakePaths

WHOLE: Final = ""  # the partition of an unpartitioned table
BATCH_ROWS: Final = 100_000
BIGINT_BITS: Final = (1 << 20) - 1
MICROS_BITS: Final = (1 << 30) - 1
ARROW: Final[Mapping[str, pa.DataType]] = {
    "string": pa.string(),
    "bigint": pa.int64(),
    "int": pa.int32(),
    "boolean": pa.bool_(),
    "date": pa.date32(),
    "double": pa.float64(),
    "timestamp": pa.timestamp("us", tz="UTC"),
}
Checksum = dict[str, list[Any]]  # column -> [non-null values, sum]


class GoldFilesError(RuntimeError):
    """The lake can't be loaded from: not local, or a table has no live version."""


@dataclass(frozen=True)
class LocalLake:
    """The files of a local lake, as `versions` reads pointers, with no Spark (ADR-0032)."""

    paths: LakePaths

    @classmethod
    def at(cls, paths: LakePaths) -> LocalLake:
        if not paths.root.startswith("file:"):
            raise GoldFilesError(
                f"the Postgres load reads a local lake, not {paths.root}: in the cloud, Redshift "
                "loads gold from S3 itself (Phase 4)"
            )
        return cls(paths)

    def path(self, key: str) -> Path:
        return Path(self.paths.uri(key).removeprefix("file:"))

    def exists(self, key: str) -> bool:
        return self.path(key).exists()

    def read_json(self, key: str) -> Any:
        return json.loads(self.path(key).read_text(encoding="utf-8"))


@dataclass(frozen=True)
class Partition:
    value: str  # the partition column's value, or WHOLE
    files: tuple[Path, ...]
    rows: int
    fingerprint: str


@dataclass(frozen=True)
class GoldTable:
    name: str
    version: str
    folder: Path
    partition_by: str | None
    partitions: Mapping[str, Partition]

    @property
    def rows(self) -> int:
        return sum(p.rows for p in self.partitions.values())

    @property
    def columns(self) -> list[str]:
        return gold.TABLES[self.name].schema.fieldNames()


def live_table(lake: LocalLake, name: str) -> GoldTable:
    """`name`'s live version, its partitions and their files."""
    version = versions.live(lake, gold.pointer(name))
    if version is None:
        raise GoldFilesError(f"gold.{name} has no live version: run `hirestream run gold` first")
    folder = lake.path(version.key(lake.paths.gold(name)))
    by = gold.TABLES[name].partition_by
    if by is None:
        groups = {WHOLE: _files(folder)}
    else:
        children = sorted(folder.iterdir()) if folder.is_dir() else []  # no rows, no folders
        groups = {
            child.name.split("=", 1)[1]: _files(child)
            for child in children
            if child.is_dir() and child.name.startswith(f"{by}=")
        }
    partitions = {
        value: Partition(value, files, _rows(files), _fingerprint(folder, files))
        for value, files in groups.items()
        if files or value == WHOLE
    }
    return GoldTable(name, version.name, folder, by, partitions)


def arrow_schema(name: str) -> pa.Schema:
    """The gold table's schema in pyarrow's types, columns in gold's order."""
    fields = gold.TABLES[name].schema.fields
    return pa.schema(
        [pa.field(f.name, ARROW[f.dataType.simpleString()], f.nullable) for f in fields]
    )


def batches(
    table: GoldTable, values: Iterable[str] | None = None, rows: int = BATCH_ROWS
) -> Iterator[pa.RecordBatch]:
    """The rows of `values`' partitions (all of them by default), in gold's column order."""
    chosen = table.partitions if values is None else {v: table.partitions[v] for v in values}
    files = [str(f) for p in chosen.values() for f in p.files]
    if not files:
        return
    schema = arrow_schema(table.name)
    partitioning = None
    if table.partition_by is not None:
        partitioning = ds.partitioning(pa.schema([schema.field(table.partition_by)]), flavor="hive")
    found = ds.dataset(
        files,
        schema=schema,
        format="parquet",
        partitioning=partitioning,
        partition_base_dir=str(table.folder),
    )
    yield from found.scanner(columns=schema.names, batch_size=rows).to_batches()


def dq_results(folder: Path, attempt: str) -> Iterator[pa.RecordBatch]:
    """A DQ attempt's results (`ops/dq_results/<run>/<layer>/<attempt>/`) as ops.dq_results'
    rows: the lake's columns in order, then the attempt."""
    files = [str(f) for f in _files(folder)]
    if not files:
        return
    for batch in ds.dataset(files, format="parquet").to_batches(batch_size=BATCH_ROWS):
        column = pa.array([attempt] * batch.num_rows, pa.string())
        yield pa.RecordBatch.from_arrays([*batch.columns, column], [*batch.schema.names, "attempt"])


def csv(batch: pa.RecordBatch) -> bytes:
    """`batch` as CSV for `COPY ... WITH (FORMAT csv)`, no header."""
    out = io.BytesIO()
    pcsv.write_csv(batch, out, pcsv.WriteOptions(include_header=False, quoting_style="all_valid"))
    return out.getvalue()


def checksum(table: GoldTable, values: Iterable[str] | None = None) -> Checksum:
    """The checksum of `values`' partitions (all of them by default)."""
    schema = arrow_schema(table.name)
    found: Checksum = {name: [0, 0] for name in schema.names}
    for batch in batches(table, values):
        for name, column in zip(batch.schema.names, batch.columns, strict=True):
            found[name][0] += len(column) - column.null_count
            found[name][1] += _sum(column, schema.field(name).type)
    return found


def _sum(column: pa.Array, kind: pa.DataType) -> Any:
    if pa.types.is_string(kind):
        projected = pc.utf8_length(column)
    elif kind == pa.int64():
        projected = pc.bit_wise_and(column, pa.scalar(BIGINT_BITS, pa.int64()))
    elif pa.types.is_date32(kind):
        projected = column.cast(pa.int32())
    elif pa.types.is_timestamp(kind):
        projected = pc.bit_wise_and(column.cast(pa.int64()), pa.scalar(MICROS_BITS, pa.int64()))
    else:  # int32 itself, a boolean's trues, a double itself
        projected = column
    total = pc.sum(projected).as_py()
    return 0 if total is None else total


def _files(folder: Path) -> tuple[Path, ...]:
    if not folder.is_dir():
        return ()
    return tuple(sorted(f for f in folder.glob("*.parquet") if not f.name.startswith((".", "_"))))


def _rows(files: Iterable[Path]) -> int:
    return sum(pq.read_metadata(f).num_rows for f in files)


def _fingerprint(folder: Path, files: Iterable[Path]) -> str:
    listing = "\n".join(f"{f.relative_to(folder)}:{f.stat().st_size}" for f in files)
    return hashlib.sha256(listing.encode("utf-8")).hexdigest()[:32]
