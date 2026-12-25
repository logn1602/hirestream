"""The gold side of a load (SPEC §11, ADR-0032): each table's live version, found through its
pointer (ADR-0024) and read with pyarrow, from local files for Postgres or from S3 for Redshift
(ADR-0062): the same code on any pyarrow file system.

- A table's **partitions** are what a load reloads one at a time: each `<column>=<value>` folder
  of a partitioned table, or the whole table as the partition ''. A partition's **fingerprint**
  is the names and sizes of its files: gold rewrites a partition as new files, so a changed
  fingerprint means changed rows. Row counts come from the files' footers, without reading rows.
- **Batches** are read in the gold schema's column order, as CSV for Postgres's `COPY`: every
  value quoted and a null left empty, so an empty string and a null stay apart.
- A **checksum** is, per column, its non-null values and a sum that a coercion would change: a
  string's length, an integer itself (a bigint's low 20 bits, so it can't overflow), a date's
  days, a timestamp's low 30 bits of microseconds, a boolean's trues, a double itself.

The gates' recorded results are read the same way, for `ops.dq_results`.
"""

from __future__ import annotations

import hashlib
import io
import json
from collections.abc import Iterable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, Protocol

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pcsv
import pyarrow.dataset as ds
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from hirestream.transforms import gold
from hirestream.transforms.common import versions
from hirestream.transforms.common.lake import LakePaths

WHOLE: Final = ""  # the partition of an unpartitioned table
BATCH_ROWS: Final = 100_000
FOOTER_THREADS: Final = 8
DQ_RUNS: Final = "state/dq_runs"  # <run id>/<layer>/<attempt>.json, a gate's records (ADR-0030)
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


class GoldLake(Protocol):
    """What reading gold needs of a lake: its paths, pointers (`exists`, `read_json`, as
    `versions` reads them) and the file system its files are on."""

    @property
    def paths(self) -> LakePaths: ...

    @property
    def filesystem(self) -> pafs.FileSystem: ...

    def location(self, key: str) -> str: ...

    def exists(self, key: str) -> bool: ...

    def read_json(self, key: str) -> Any: ...


@dataclass(frozen=True)
class LocalLake:
    """The files of a local lake, as `versions` reads pointers, with no Spark (ADR-0032)."""

    paths: LakePaths

    @classmethod
    def at(cls, paths: LakePaths) -> LocalLake:
        if not paths.root.startswith("file:"):
            raise GoldFilesError(
                f"the Postgres load reads a local lake, not {paths.root}: in the cloud, "
                "`hirestream cloud load` loads Redshift from S3 (ADR-0062)"
            )
        return cls(paths)

    def path(self, key: str) -> Path:
        return Path(self.paths.uri(key).removeprefix("file:"))

    @property
    def filesystem(self) -> pafs.FileSystem:
        return pafs.LocalFileSystem()

    def location(self, key: str) -> str:
        return str(self.path(key))

    def exists(self, key: str) -> bool:
        return self.path(key).exists()

    def read_json(self, key: str) -> Any:
        return json.loads(self.path(key).read_text(encoding="utf-8"))


@dataclass(frozen=True)
class FileSystemLake:
    """A lake on any pyarrow file system: S3 for Redshift's load (ADR-0062), where `base` is the
    bucket. Reads gold, its pointers and the runs' records, never bronze."""

    paths: LakePaths
    filesystem: pafs.FileSystem
    base: str  # the lake root's path on `filesystem`

    def location(self, key: str) -> str:
        return f"{self.base}/{key}"

    def exists(self, key: str) -> bool:
        found: pafs.FileInfo = self.filesystem.get_file_info(self.location(key))
        return bool(found.type != pafs.FileType.NotFound)

    def read_json(self, key: str) -> Any:
        with self.filesystem.open_input_stream(self.location(key)) as handle:
            return json.loads(handle.read().decode("utf-8"))


@dataclass(frozen=True)
class Partition:
    value: str  # the partition column's value, or WHOLE
    files: tuple[str, ...]  # paths on the table's file system
    sizes: tuple[int, ...]  # each file's bytes, as listed
    rows: int
    fingerprint: str
    # The column names of its files, in their order: one tuple when they agree. Redshift's COPY
    # matches Parquet columns by position (ADR-0062).
    columns: frozenset[tuple[str, ...]] = frozenset()


@dataclass(frozen=True)
class GoldTable:
    name: str
    version: str
    folder: str  # the live version's folder on `filesystem`
    partition_by: str | None
    partitions: Mapping[str, Partition]
    filesystem: pafs.FileSystem

    @property
    def rows(self) -> int:
        return sum(p.rows for p in self.partitions.values())

    @property
    def columns(self) -> list[str]:
        return gold.TABLES[self.name].schema.fieldNames()


def live_table(lake: GoldLake, name: str) -> GoldTable:
    """`name`'s live version, its partitions and their files."""
    version = versions.live(lake, gold.pointer(name))
    if version is None:
        raise GoldFilesError(f"gold.{name} has no live version: run `hirestream run gold` first")
    fs = lake.filesystem
    folder = lake.location(version.key(lake.paths.gold(name)))
    by = gold.TABLES[name].partition_by
    if by is None:
        groups = {WHOLE: _files(fs, folder)}
    else:  # a version with no rows has no partition folders
        groups = {
            child.base_name.split("=", 1)[1]: _files(fs, child.path)
            for child in _listing(fs, folder)
            if child.type == pafs.FileType.Directory and child.base_name.startswith(f"{by}=")
        }
    footers = _footers(fs, [f.path for files in groups.values() for f in files])
    partitions = {
        value: Partition(
            value,
            tuple(f.path for f in files),
            tuple(int(f.size or 0) for f in files),
            sum(footers[f.path][0] for f in files),
            _fingerprint(folder, files),
            frozenset(footers[f.path][1] for f in files),
        )
        for value, files in groups.items()
        if files or value == WHOLE
    }
    return GoldTable(name, version.name, folder, by, partitions, fs)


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
    files = [f for p in chosen.values() for f in p.files]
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
        partition_base_dir=table.folder,
        filesystem=table.filesystem,
    )
    yield from found.scanner(columns=schema.names, batch_size=rows).to_batches()


@dataclass(frozen=True)
class DqAttempt:
    """One attempt at a run's gate, complete once its record exists (ADR-0030)."""

    run_id: str
    layer: str
    attempt: str

    @property
    def record(self) -> str:
        return f"{DQ_RUNS}/{self.run_id}/{self.layer}/{self.attempt}.json"


def dq_attempts(lake: GoldLake) -> list[DqAttempt]:
    """Every attempt the lake recorded, in the order of their records' names."""
    root = lake.location(DQ_RUNS)
    found = lake.filesystem.get_file_info(
        pafs.FileSelector(root, recursive=True, allow_not_found=True)
    )
    names = sorted(f.path for f in found if f.type == pafs.FileType.File)
    parts = [n.removeprefix(f"{root}/").removesuffix(".json").split("/") for n in names]
    return [DqAttempt(*p) for n, p in zip(names, parts, strict=True) if _is_record(n, p)]


def _is_record(name: str, parts: Sequence[str]) -> bool:
    """Whether a file under DQ_RUNS is a gate's record, not a checksum Hadoop hid beside it."""
    return len(parts) == 3 and name.endswith(".json") and not parts[-1].startswith((".", "_"))


def dq_results(lake: GoldLake, attempt: DqAttempt) -> Iterator[pa.RecordBatch]:
    """An attempt's results (`ops/dq_results/<run>/<layer>/<attempt>/`) as ops.dq_results' rows:
    the lake's columns in order, then the attempt."""
    folder = lake.location(str(lake.read_json(attempt.record)["results"]))
    files = [f.path for f in _files(lake.filesystem, folder)]
    if not files:
        return
    found = ds.dataset(files, format="parquet", filesystem=lake.filesystem)
    for batch in found.to_batches(batch_size=BATCH_ROWS):
        column = pa.array([attempt.attempt] * batch.num_rows, pa.string())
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


def _listing(fs: pafs.FileSystem, folder: str) -> list[pafs.FileInfo]:
    found = fs.get_file_info(pafs.FileSelector(folder, allow_not_found=True))
    return sorted(found, key=lambda info: info.path)


def _files(fs: pafs.FileSystem, folder: str) -> list[pafs.FileInfo]:
    """A folder's Parquet files, without Hadoop's hidden checksums and markers."""
    return [
        info
        for info in _listing(fs, folder)
        if info.type == pafs.FileType.File
        and info.base_name.endswith(".parquet")
        and not info.base_name.startswith((".", "_"))
    ]


def _footers(fs: pafs.FileSystem, paths: Sequence[str]) -> dict[str, tuple[int, tuple[str, ...]]]:
    """Each file's rows and column names, from its footer. In threads: on S3 each footer is a
    round trip or two, and a partitioned table has a file per date."""

    def read(path: str) -> tuple[int, tuple[str, ...]]:
        meta = pq.read_metadata(path, filesystem=fs)
        return meta.num_rows, tuple(meta.schema.to_arrow_schema().names)

    with ThreadPoolExecutor(max_workers=FOOTER_THREADS) as pool:
        return dict(zip(paths, pool.map(read, paths), strict=True))


def _fingerprint(folder: str, files: Iterable[pafs.FileInfo]) -> str:
    """The files' names under the version's folder and their sizes: the same on any file system,
    so a table reads the same fingerprint locally and on S3."""
    listing = "\n".join(f"{f.path.removeprefix(folder + '/')}:{f.size}" for f in files)
    return hashlib.sha256(listing.encode("utf-8")).hexdigest()[:32]
