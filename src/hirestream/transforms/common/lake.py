"""Lake paths and IO with one code path for a local directory and for S3 (ADR-0018, ADR-0003 G2).

Every path is a URI under one root: `file:/abs/path` locally, `s3a://bucket[/prefix]` in the
cloud. A *key* is a path relative to that root (`bronze/scheduling/yyyy=2026/.../part-00000...`).
Lineage and state record keys, never URIs, so outputs don't depend on where the lake lives.

Filesystem calls go through Hadoop's FileSystem API in the Spark JVM, the client Spark itself
reads and writes with, so listings, existence checks and state files behave the same on a laptop
and on EMR, with no extra dependency to ship.
"""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

from pyspark.sql import Column, DataFrame, Observation, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

from hirestream.transforms.common.lineage import ARRIVAL_TS, SOURCE_FILE, SOURCE_LINE
from hirestream.transforms.common.session import jvm

LAYERS: Final = ("bronze", "silver", "gold", "quarantine", "state", "ops")  # ops: DQ results
DELETABLE: Final = ("silver", "gold", "quarantine", "state")  # never bronze (SPEC §8)
FILE_NAME: Final = "_file_name"  # read_parquet_partitions: the file a row came from
# S3A's conditional writes (Hadoop 3.4.2, HADOOP-19256; ADR-0061): a create sends
# `If-None-Match: *`, a replace `If-Match: <etag>`, and S3 refuses either with a 412 that S3A
# raises on close as RemoteFileChangedException.
IF_ABSENT: Final = "fs.option.create.conditional.overwrite"
IF_ETAG: Final = "fs.option.create.conditional.overwrite.etag"
REFUSED: Final = "org.apache.hadoop.fs.s3a.RemoteFileChangedException"
CONFLICT: Final = "ConditionalRequestConflict"  # a 409: another conditional write was in flight
LINE_SCHEMA: Final = StructType(
    [
        StructField("value", StringType()),
        StructField(SOURCE_FILE, StringType()),
        StructField(SOURCE_LINE, IntegerType()),
        StructField(ARRIVAL_TS, TimestampType()),
    ]
)


@dataclass(frozen=True)
class LakePaths:
    """Path arithmetic under a lake root. Pure: no Spark and no IO."""

    root: str

    @classmethod
    def from_root(cls, root: str | os.PathLike[str]) -> LakePaths:
        """Accepts a local path (relative paths resolve against the working directory), a
        `file:` URI, or an object-store URI such as `s3a://bucket/prefix`."""
        text = os.fspath(root)
        if text.startswith("file:"):
            text = text.removeprefix("file:")
            text = text.removeprefix("//") if text.startswith("///") else text
        elif "://" in text:
            scheme, rest = text.split("://", 1)
            if not scheme or not rest.strip("/"):
                raise ValueError(f"lake root {text!r} names no bucket")
            return cls(f"{scheme}://{rest.rstrip('/')}")
        return cls("file:" + os.path.abspath(text))

    def uri(self, key: str) -> str:
        return f"{self.root}/{_checked(key)}"

    def key(self, uri: str) -> str:
        """The key of a URI under this root, as Hadoop spells it (decoded)."""
        prefix = f"{self.root}/"
        if not uri.startswith(prefix) or uri == prefix:
            raise ValueError(f"{uri!r} is not under the lake root {self.root!r}")
        return uri.removeprefix(prefix)

    def layer(self, layer: str, *parts: str) -> str:
        """The key of `parts` inside a layer, e.g. layer("silver", "scheduling_events")."""
        if layer not in LAYERS:
            raise ValueError(f"unknown layer {layer!r}; choose from {LAYERS}")
        return _checked("/".join((layer, *parts)))

    def bronze(self, source: str) -> str:
        return self.layer("bronze", source)

    def silver(self, table: str) -> str:
        return self.layer("silver", table)

    def gold(self, table: str) -> str:
        return self.layer("gold", table)

    def quarantine(self, source: str) -> str:
        return self.layer("quarantine", source)

    def ops(self, *parts: str) -> str:
        """Operational records, such as DQ results (SPEC §12.1): append-only, never deleted."""
        return self.layer("ops", *parts)

    def state(self, *parts: str) -> str:
        return self.layer("state", *parts)


@dataclass(frozen=True, order=True)
class FileInfo:
    key: str
    size: int
    mtime_ms: int  # file mtime locally, LastModified on S3: the object's arrival (ADR-0012)


class PreconditionFailed(RuntimeError):
    """A conditional write on S3 found the object other than expected: another writer had
    created or replaced it first (ADR-0061)."""


@dataclass(frozen=True)
class Tagged:
    """A small JSON file and, on S3, the ETag it was read at, for a conditional replace."""

    value: Any
    etag: str | None  # None on a local lake, which has one writer and no conditions


class Lake:
    """The lake seen from a Spark job: listings, small state files, and table reads and writes."""

    def __init__(self, spark: SparkSession, paths: LakePaths) -> None:
        self.spark = spark
        self.paths = paths
        self._jvm = jvm(spark)
        self._hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

    # -- filesystem ---------------------------------------------------------------------------

    def exists(self, key: str) -> bool:
        fs, path = self._resolve(key)
        return bool(fs.exists(path))

    def list_files(self, prefixes: str | Sequence[str]) -> list[FileInfo]:
        """Every visible file at or under the prefixes, sorted by key; a missing prefix is skipped.

        One Spark job lists them in the JVM (the `binaryFile` source, which reads no content when
        only its metadata is selected). A py4j call per file made listing 1,378 files take 11-78 s
        on this VM, against about 1 s here (ADR-0019). Hidden by Spark's own file-index rule: any
        name below a prefix that starts with "." or with "_" (unless it contains "=", like a
        partition directory), so temp files, `_SUCCESS`, checksum files and `_runs/` are never
        inputs. A hidden prefix can still be listed by naming it. An empty file isn't listed:
        Spark makes no split for it, and it holds no lines anyway.
        """
        keys = [prefixes] if isinstance(prefixes, str) else list(prefixes)
        uris = [self.paths.uri(key) for key in keys if self.exists(key)]
        if not uris:
            return []
        listing = (
            self.spark.read.format("binaryFile")
            .option("recursiveFileLookup", "true")
            .load(uris)
            .select(
                self._key_of(F.col("path")).alias("key"),
                F.col("length"),
                F.unix_millis("modificationTime").alias("mtime_ms"),
            )
        )
        return sorted({FileInfo(r.key, int(r.length), int(r.mtime_ms)) for r in listing.collect()})

    def read_text(self, key: str) -> str:
        fs, path = self._resolve(key)
        stream = fs.open(path)
        try:
            data: bytes = self._jvm.org.apache.commons.io.IOUtils.toByteArray(stream)
        finally:
            stream.close()
        return data.decode("utf-8")

    def write_new_text(self, key: str, text: str) -> None:
        """Write a small file that must not exist yet (state is append-only, like bronze).
        Raises FileExistsError if the key exists, before or during the write.

        - **S3:** one PUT with `If-None-Match: *`, so S3 itself refuses a key that exists: two
          writers racing for a key can't both win (ADR-0061). The object appears whole.
        - **Local:** the bytes go to a hidden temp file beside the target, which is then renamed
          into place, so a reader sees either nothing or the whole file.
        """
        if self.paths.root.startswith("s3a:"):
            try:
                self._put(key, text, if_absent=True)
            except PreconditionFailed:
                raise FileExistsError(key) from None
            return
        fs, path = self._resolve(key)
        if fs.exists(path):
            raise FileExistsError(key)
        temp = self._jvm.org.apache.hadoop.fs.Path(
            path.getParent(), f".{path.getName()}.{uuid.uuid4().hex}.tmp"
        )
        try:
            out = fs.create(temp, False)
            try:
                out.write(bytearray(text.encode("utf-8")))
            finally:
                out.close()
            if not fs.rename(temp, path):  # Hadoop's rename never replaces an existing file
                raise FileExistsError(key)
        finally:
            if fs.exists(temp):
                fs.delete(temp, False)

    def read_json(self, key: str) -> Any:
        return json.loads(self.read_text(key))

    def write_new_json(self, key: str, value: Any) -> None:
        self.write_new_text(key, _json_text(value))

    def write_once_json(self, key: str, value: Any) -> None:
        """Like `write_new_json`, but writing the same value again is a no-op, so a retried step
        can record what it already recorded. A different value still raises FileExistsError."""
        try:
            self.write_new_json(key, value)
        except FileExistsError:
            if self.read_text(key) != _json_text(value):
                raise

    def store(self, key: str) -> str:
        """The file system behind `key`, and whether it offers conditional creates (ADR-0061)."""
        fs, path = self._resolve(key)
        offers = bool(fs.hasPathCapability(path, IF_ABSENT))
        return f"{fs.getClass().getName()}, conditional create {'offered' if offers else 'absent'}"

    def read_json_tagged(self, key: str) -> Tagged | None:
        """The JSON at `key` with, on S3, the ETag it was read at; None when there is none.

        The ETag is read before the content: a change in between leaves an ETag older than the
        content, so the replace that names it is refused, never a replace of content unseen.
        """
        fs, path = self._resolve(key)
        try:
            status = fs.getFileStatus(path)
        except Exception as exc:  # py4j's error; Spark code may not import py4j (ADR-0018)
            if _java_class(exc) == "java.io.FileNotFoundException":
                return None
            raise
        etag = str(status.getEtag()) if self.paths.root.startswith("s3a:") else None
        return Tagged(self.read_json(key), etag)

    def swap_json(self, key: str, value: Any, *, expected: Tagged | None) -> None:
        """Replace `key` only if it is still what `expected` read (None: only if absent).

        - **S3:** one PUT with `If-Match` on `expected`'s ETag, or `If-None-Match: *`; S3
          refuses it when another writer got there first, and this raises PreconditionFailed.
          A true compare-and-swap: the version pointer's publish (ADR-0024, ADR-0061).
        - **Local:** `replace_json`, unconditionally: a local lake has one writer (Airflow runs
          a source's jobs one at a time), and the caller has already compared.
        """
        if not self.paths.root.startswith("s3a:"):
            self.replace_json(key, value)
            return
        if expected is None:
            self._put(key, _json_text(value), if_absent=True)
            return
        if not expected.etag:
            raise ValueError(f"{key}: a conditional replace on S3 needs the ETag it was read at")
        self._put(key, _json_text(value), etag=expected.etag)

    def _put(
        self, key: str, text: str, *, if_absent: bool = False, etag: str | None = None
    ) -> None:
        """One conditional PUT through S3A's `createFile` builder. `must`, not `opt`: a file
        system without conditional writes refuses the build instead of writing anyway."""
        fs, path = self._resolve(key)
        builder = fs.createFile(path).overwrite(not if_absent)
        if if_absent:
            builder = builder.must(IF_ABSENT, True)
        if etag is not None:
            builder = builder.must(IF_ETAG, etag)
        try:
            out = builder.build()
            try:
                out.write(bytearray(text.encode("utf-8")))
            finally:
                out.close()  # the PUT, and its precondition, happen here
        except Exception as exc:  # py4j's error; Spark code may not import py4j (ADR-0018)
            if _java_class(exc) == REFUSED or CONFLICT in _java_message(exc):
                condition = "absent" if if_absent else f"at ETag {etag}"
                raise PreconditionFailed(f"{key}: no longer {condition}") from None
            raise

    def replace_json(self, key: str, value: Any) -> None:
        """Replace a small file so that a reader sees the old content or the new, never a mix
        or nothing: the pointer to a source's live version (ADR-0024).

        - **Local (`file:`):** the text goes to a hidden temp file beside the target, then one
          `os.replace` puts it in place, which is atomic on a POSIX file system. Hadoop's own
          rename refuses to replace a file, and replacing by delete-then-rename leaves a gap.
        - **S3 (`s3a:`):** S3A uploads on close, so the object appears whole in one PUT, and S3
          reads are strongly consistent. Nothing relies on a rename (ADR-0003 G2).
        """
        text = _json_text(value)
        if self.paths.root.startswith("file:"):
            target = Path(self.paths.uri(key).removeprefix("file:"))
            target.parent.mkdir(parents=True, exist_ok=True)
            temp = target.with_name(f".{target.name}.{uuid.uuid4().hex}.tmp")
            try:
                temp.write_text(text, encoding="utf-8")
                # A checksum Hadoop wrote for an older copy would fail every later read.
                target.with_name(f".{target.name}.crc").unlink(missing_ok=True)
                os.replace(temp, target)
            finally:
                temp.unlink(missing_ok=True)
        elif self.paths.root.startswith("s3a:"):
            fs, path = self._resolve(key)
            out = fs.create(path, True)
            try:
                out.write(bytearray(text.encode("utf-8")))
            finally:
                out.close()
        else:
            raise ValueError(f"replacing {key!r} atomically needs a file: or s3a: lake root")

    def children(self, key: str) -> list[str]:
        """The names directly under `key`, sorted, hidden ones included (versions are hidden,
        ADR-0024); empty when `key` doesn't exist. Hadoop's checksum files are left out."""
        fs, path = self._resolve(key)
        if not fs.exists(path) or not fs.getFileStatus(path).isDirectory():
            return []
        return sorted(str(status.getPath().getName()) for status in fs.listStatus(path))

    def read_json_files(self, prefix: str) -> list[Any]:
        """The value of every visible `.json` file under `prefix`, in key order, read in one Spark
        job. A history of state records only grows, and a py4j call per file would make reading
        it slower with every run (ADR-0019)."""
        files = [f for f in self.list_files(prefix) if f.key.endswith(".json")]
        if not files:
            return []
        texts = self.spark.read.text([self.paths.uri(f.key) for f in files], wholetext=True)
        rows = texts.select(
            self._key_of(F.col("_metadata.file_path")).alias("key"), F.col("value")
        ).collect()
        return [json.loads(row.value) for row in sorted(rows, key=lambda row: row.key)]

    def delete_tree(self, key: str) -> None:
        """Delete everything at or under `key`. Bronze is append-only, so this refuses anything in
        it; rebuilding a source deletes only what silver derived from it."""
        if key.split("/")[0] not in DELETABLE:
            raise PermissionError(f"refusing to delete {key!r}: only {DELETABLE} can be deleted")
        fs, path = self._resolve(key)
        if fs.exists(path):
            fs.delete(path, True)

    # -- tables -------------------------------------------------------------------------------

    def read_lines(self, keys: Sequence[str]) -> DataFrame:
        """The raw lines of the given files, one row per line (gzip is decompressed by its
        extension), with each file's key, the line's number in it (from 1) and the file's arrival
        time. Lines are read as text so that one bad line can be quarantined on its own (SPEC §9.1).
        """
        if not keys:
            return self.spark.createDataFrame([], LINE_SCHEMA)
        lines = self.spark.read.text([self.paths.uri(k) for k in keys]).select(
            F.col("value"),
            self._key_of(F.col("_metadata.file_path")).alias(SOURCE_FILE),
            F.col("_metadata.file_modification_time").alias(ARRIVAL_TS),
            F.col("_metadata.file_block_start").alias("_split"),
            F.monotonically_increasing_id().alias("_read_order"),
        )
        # A task reads a split's lines in order, one after another, and the id grows by one per
        # row a task reads, so a line's place in its split is its id less the split's first id.
        # Splits of one file (a large uncompressed file; gzip is never split) are ordered by
        # where they start. A small aggregate, one row per split, gives each split's first id
        # and its offset in the file, joined back by broadcast. The first version numbered lines
        # with a window over each file, which shuffled and sorted every raw line, and at the HRIS
        # full preset (14 M lines in 8 partitions) its spills ran a 1 GB heap out of memory
        # (ADR-0023).
        per_split = lines.groupBy(SOURCE_FILE, "_split").agg(
            F.min("_read_order").alias("_first"), F.count(F.lit(1)).alias("_rows")
        )
        earlier = (
            Window.partitionBy(SOURCE_FILE)
            .orderBy("_split")
            .rowsBetween(Window.unboundedPreceding, -1)
        )
        splits = per_split.select(
            SOURCE_FILE,
            "_split",
            "_first",
            F.coalesce(F.sum("_rows").over(earlier), F.lit(0)).alias("_before"),
        )
        number = F.col("_read_order") - F.col("_first") + F.col("_before") + 1
        return lines.join(F.broadcast(splits), [SOURCE_FILE, "_split"]).select(
            "value", SOURCE_FILE, number.cast(IntegerType()).alias(SOURCE_LINE), ARRIVAL_TS
        )

    def read_parquet(self, key: str, schema: StructType) -> DataFrame:
        """A Parquet table read with `schema`, or an empty frame if nothing was written yet."""
        if not self.exists(key):
            return self.spark.createDataFrame([], schema)
        return self.spark.read.schema(schema).parquet(self.paths.uri(key))

    def read_parquet_partitions(
        self, key: str, column: str, values: Sequence[str], schema: StructType
    ) -> DataFrame:
        """The rows of the `<column>=<value>` directories under `key`, read with `schema`, plus
        `column` (a string) and each row's file name (`_file_name`). Both are per-file constants,
        so nothing is computed per row: decoding each row's file path and joining on it cost 7
        times the scan itself (ADR-0022). Only the named directories are read."""
        full = StructType([*schema.fields, StructField(column, StringType())])
        if not values:
            return self.spark.createDataFrame(
                [], StructType([*full.fields, StructField(FILE_NAME, StringType())])
            )
        uris = [self.paths.uri(f"{key}/{column}={value}") for value in values]
        rows = self.spark.read.schema(full).option("basePath", self.paths.uri(key)).parquet(*uris)
        return rows.select("*", F.col("_metadata.file_name").alias(FILE_NAME))

    def write_partitioned(
        self,
        df: DataFrame,
        key: str,
        partition_by: Sequence[str],
        sort_by: Sequence[str] = (),
        tasks: int | None = None,
        observe: tuple[Observation, Sequence[Column]] | None = None,
    ) -> None:
        """Replace the partitions `df` contains and leave every other partition alone.

        One file per partition, rows sorted by `sort_by`, so a re-run rewrites the same layout.
        `tasks` spreads the write over that many tasks instead of the session's shuffle
        partitions: about one per table partition keeps each task's sort in memory. A few tasks
        holding many partitions each spill, and merging many spill files on a 1 GB heap ran it
        out of memory at the HRIS full preset (ADR-0023).

        `observe` is (observation, metrics) over the rows as they are written. The metrics are
        computed in the write's own tasks, which Spark applies once per successful task; one
        observed before the write's shuffle would count again if that stage were re-run.
        """
        if not partition_by:
            raise ValueError("partition_by is empty: an overwrite would replace the whole table")
        spread = (
            df.repartition(*partition_by) if tasks is None else df.repartition(tasks, *partition_by)
        )
        ordered = spread.sortWithinPartitions(*partition_by, *sort_by)
        if observe is not None:
            observation, metrics = observe
            ordered = ordered.observe(observation, *metrics)
        (
            ordered.write.option("partitionOverwriteMode", "dynamic")  # per write, not per session
            .mode("overwrite")
            .partitionBy(*partition_by)
            .parquet(self.paths.uri(key))
        )

    def write_table(
        self,
        df: DataFrame,
        key: str,
        partition_by: Sequence[str] = (),
        sort_by: Sequence[str] = (),
        tasks: int | None = None,
    ) -> int:
        """Replace the whole table at `key` with `df`: a rebuild. Every old file goes, partitions
        `df` no longer has included. One file per partition (one in all when unpartitioned), rows
        sorted by `sort_by`, so the same input rewrites the same layout. Returns the rows written.

        - **Not atomic:** Spark deletes the old files as the write starts, so a crash mid-write
          leaves the table incomplete. Callers commit a record after their writes and redo them
          until it exists.
        - **`repartition(1)`, not `coalesce(1)`:** coalesce would pull the work before the write
          (a whole merge) into one task.
        - **The count comes from the write itself,** an observed metric of its result tasks,
          which Spark applies once per successful task. Reading 548 partition footers back to
          count them took 25-34 s on this VM (ADR-0022).
        """
        if not partition_by:
            spread = df.repartition(1)
        elif tasks is None:
            spread = df.repartition(*partition_by)
        else:  # about one task per table partition keeps each task's sort in memory
            spread = df.repartition(tasks, *partition_by)
        counted = Observation(f"write_table-{uuid.uuid4().hex}")
        ordered = _sorted_within(spread, [*partition_by, *sort_by])
        writer = (
            ordered.observe(counted, F.count(F.lit(1)).alias("rows"))
            .write.option("partitionOverwriteMode", "static")  # the session default is dynamic
            .mode("overwrite")
        )
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.parquet(self.paths.uri(key))
        return int(counted.get["rows"])

    def write_new_parquet(self, df: DataFrame, key: str, sort_by: Sequence[str] = ()) -> None:
        """Write `df` as one Parquet file into a directory that must not exist yet, rows sorted
        by `sort_by`: an append-only landing such as an ATS extract (SPEC §8). Spark's committer
        writes into `_temporary/` and moves the file into place at the end. Readers still must
        not trust the directory on its own: a commit record names the directories that are done.
        """
        if self.exists(key):
            raise FileExistsError(key)
        _sorted_within(df.coalesce(1), sort_by).write.mode("errorifexists").parquet(
            self.paths.uri(key)
        )

    def _key_of(self, uri: Column) -> Column:
        """The lake key of a file URI as Spark reports it. Spark URL-encodes file paths (a space
        reads %20) and Hadoop's own paths, and so the manifest's keys, don't: decode, keeping '+'
        literal as a URI path does. A file outside the root fails the job instead of being given a
        wrong key."""
        decoded = F.url_decode(F.replace(uri, F.lit("+"), F.lit("%2B")))
        prefix = f"{self.paths.root}/"
        return F.when(
            decoded.startswith(prefix), F.substr(decoded, F.lit(len(prefix) + 1))
        ).otherwise(
            F.raise_error(F.concat(F.lit(f"file outside the lake root {prefix}: "), decoded))
        )

    def _resolve(self, key: str) -> tuple[Any, Any]:
        path = self._jvm.org.apache.hadoop.fs.Path(self.paths.uri(key))
        return path.getFileSystem(self._hadoop_conf), path


def _checked(key: str) -> str:
    names = key.split("/")
    if not key or any(name in ("", ".", "..") for name in names):
        raise ValueError(f"invalid lake key {key!r}")
    return key


def _json_text(value: Any) -> str:
    return json.dumps(value, indent=2, sort_keys=True) + "\n"


def _java_class(exc: Exception) -> str:
    """The Java class of a py4j error, "" for any other exception."""
    java = getattr(exc, "java_exception", None)
    return "" if java is None else str(java.getClass().getName())


def _java_message(exc: Exception) -> str:
    java = getattr(exc, "java_exception", None)
    return "" if java is None else str(java.getMessage() or "")


def _sorted_within(df: DataFrame, columns: Sequence[str]) -> DataFrame:
    """`sortWithinPartitions`, which PySpark 4 refuses to call without a column."""
    return df.sortWithinPartitions(*columns) if columns else df
