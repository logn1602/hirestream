"""Running a stream source's silver job: discovery, the writes, and the run's records (ADR-0019).

The source's table, quarantine and manifest are versioned together (`versions`, ADR-0024). A
run, in order:
1. If the live version holds its manifest record, it already finished: make sure its
   touched-partitions file exists, and stop.
2. Choose the version to write: a new one, named after the run, for bulk or before the source's
   first publish; the live one otherwise. A new version's folders are emptied first.
3. Discover new objects, and build rows and quarantine rows from their lines.
4. Bulk: write the rows and the quarantine rows straight into the new version, one job each.
   Incremental: anti-join the batch's rows against the rows already in the partitions they fall
   in, then rewrite only the partitions that gained a row (a row already in silver wins); the
   same for quarantine, keyed on the line (`_source_file`, `_source_line`).
5. Write the manifest record (objects, counts, touched partitions) into the version. A new
   version is then published, the commit point of a bulk run, and the versions before the one
   it replaced are deleted. Last, the touched partitions file.

A crash before step 5 leaves no record in the live version, so a retry processes the objects
again. The merges make that harmless: nothing is added twice, and the touched set is a function
of the batch. A bulk run that crashes before publishing leaves the old version live and whole.

Nothing is cached: caching the lines and the rows built from them ran Spark's default 1 GB heap
out of memory on the job board's dev batch. Every job reads the batch's bronze again instead, so
bulk writes each table in one job, and the counts are observed metrics of jobs that run anyway
(ADR-0019, amended 2026-11-30).
"""

from __future__ import annotations

import math
import uuid
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime
from functools import reduce
from typing import Any, Final

from pyspark.sql import Column, DataFrame, Observation, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from hirestream.transforms.common import manifest, versions
from hirestream.transforms.common.lake import FileInfo, Lake
from hirestream.transforms.common.lineage import SOURCE_FILE, SOURCE_LINE, RunContext
from hirestream.transforms.common.manifest import Mode, RunRecord
from hirestream.transforms.common.observed import observed_metrics
from hirestream.transforms.common.quarantine import ReasonCode
from hirestream.transforms.common.stream import Built

# (lines, run, dedup partitions) -> rows deduplicated within the batch, quarantine rows, and the
# observed count of the lines (`stream.counted`)
Build = Callable[[DataFrame, RunContext, int], Built]

# Bronze bytes per task of the deduplication's sort. Job board bronze is 63 gzip bytes a line at
# both dev and full, so a task sorts about 33,000 rows: its share of a 1 GB heap with 10 tasks
# running (ADR-0019, amended 2026-11-30).
BYTES_PER_TASK: Final = 2 * 1024 * 1024

# The incremental merge unions a partition's rows with the batch's new rows, whose lineage runs
# back, uncached, through the classification's dozens of aliased checks. Inferring constraints
# across that union grew without bound: it ran even a 4 GB heap out of memory planning a
# four-line batch. Off, the optimizer only skips filters it would have inferred, so results are
# the same (ADR-0019, amended 2026-11-30). Bulk has no union and plans in under a second with it on.
MERGE_CONFS: Final[Mapping[str, str]] = {"spark.sql.constraintPropagation.enabled": "false"}


@dataclass(frozen=True)
class StreamSource:
    """What the runner needs to know about one stream source."""

    name: str  # the folder under bronze/ and quarantine/, e.g. "scheduling"
    table: str  # the silver table, e.g. "scheduling_events"
    schema: StructType  # the silver table, partition column last
    quarantine_schema: StructType  # the quarantine table, partition column last
    build: Build
    key: str = "event_id"
    partition: str = "event_date"


@dataclass(frozen=True)
class SilverRun:
    record: RunRecord
    skipped: bool  # the run had already finished: nothing was done
    partitions: int | None = None  # the deduplication's tasks; None when skipped
    version: str | None = None  # the version the run wrote into (or found it had, if skipped)
    published: bool = False  # the run published that version: it was new


@dataclass(frozen=True)
class _Batch:
    """A batch's rows and quarantine rows, and what the runner needs to count and write them."""

    rows: DataFrame
    rejected: DataFrame
    lines: Observation  # the lines read, filled by the first job that runs either frame
    partitions: int


def dedup_partitions(objects: Sequence[FileInfo], cores: int) -> int:
    """How many tasks the deduplication's sort is spread over: one per BYTES_PER_TASK of the
    batch's bronze, and at least one per core."""
    return max(cores, math.ceil(sum(f.size for f in objects) / BYTES_PER_TASK))


def run(
    lake: Lake,
    source: StreamSource,
    run_context: RunContext,
    *,
    mode: Mode,
    as_of: datetime,
    window: int,
    arrived_by: datetime | None = None,
) -> SilverRun:
    """Build one source's silver from its bronze. An incremental run lists the `window` hours
    before `arrived_by`, by default its `as_of`. The two differ when simulated days arrive in
    real time, as Firehose files them (ADR-0065)."""
    silver, quarantine, manifests = all_roots = roots(lake, source)
    live = versions.live(lake, source.name)
    if live is not None:
        committed = manifest.record_key(live.key(manifests), run_context.run_id)
        if lake.exists(committed):
            record = RunRecord.from_json(lake.read_json(committed))
            _write_touched(lake, source, record)
            return SilverRun(record, skipped=True, version=live.name)
    if mode != "bulk" and live is None:
        versions.require_versioned(lake, all_roots)  # an older lake: only bulk can start over
    version = versions.target(lake, all_roots, run_context.run_id, live, new=mode == "bulk")
    keys = (version.key(silver), version.key(quarantine))
    objects = manifest.discover(
        lake,
        source.name,
        mode=mode,
        until=arrived_by or as_of,
        window=window,
        manifest=version.key(manifests),
    )
    partitions = dedup_partitions(objects, lake.spark.sparkContext.defaultParallelism)
    counts: dict[str, Any] = {"lines": 0, "written": 0, "duplicates": 0, "quarantined": {}}
    touched: tuple[date, ...] = ()
    if objects:
        batch = _batch(lake, source, objects, run_context, partitions)
        counts, touched = (_rebuild if mode == "bulk" else _merge)(lake, source, batch, *keys)
    record = RunRecord(
        run_id=run_context.run_id,
        source=source.name,
        mode=mode,
        as_of=as_of,
        objects=tuple(objects),
        counts={"objects": len(objects), **counts},
        touched=touched,
    )
    # The commit point: the record, in a live version; the publish, for a new one.
    lake.write_new_json(
        manifest.record_key(version.key(manifests), run_context.run_id), record.to_json()
    )
    published = version != live
    if published:
        versions.publish(lake, source.name, version, replacing=live)
        versions.prune(lake, all_roots, keep=(version, live))
    _write_touched(lake, source, record)
    return SilverRun(
        record, skipped=False, partitions=partitions, version=version.name, published=published
    )


def roots(lake: Lake, source: StreamSource) -> tuple[str, str, str]:
    """The folders a source's versions live in: its silver table, quarantine and manifest."""
    return (
        lake.paths.silver(source.table),
        lake.paths.quarantine(source.name),
        manifest.manifest_root(lake, source.name),
    )


def _batch(
    lake: Lake,
    source: StreamSource,
    objects: Sequence[FileInfo],
    run_context: RunContext,
    partitions: int,
) -> _Batch:
    built = source.build(lake.read_lines([f.key for f in objects]), run_context, partitions)
    return _Batch(built.rows, built.rejected, built.lines, partitions)


def _rebuild(
    lake: Lake, source: StreamSource, batch: _Batch, silver: str, quarantine: str
) -> tuple[dict[str, Any], tuple[date, ...]]:
    """Bulk: the new version is empty, so the rows and the quarantine rows go straight in."""
    written = _observation(source, "rows")
    lake.write_partitioned(
        batch.rows,
        silver,
        [source.partition],
        [source.key],
        tasks=batch.partitions,  # a few dates a task; Spark's 8 would sort a whole batch in 8
        observe=(
            written,
            [F.count(F.lit(1)).alias("rows"), F.collect_set(source.partition).alias("dates")],
        ),
    )
    reasons = _observation(source, "rejects")
    lake.write_partitioned(
        batch.rejected,
        quarantine,
        [source.partition],
        [SOURCE_FILE, SOURCE_LINE],
        observe=(reasons, _by_reason()),
    )
    rows = observed_metrics(written, {"rows": 0, "dates": []})
    dates = sorted(d for d in rows["dates"] if d is not None)
    return _counts(batch, rows["rows"], reasons), tuple(dates)


def _merge(
    lake: Lake, source: StreamSource, batch: _Batch, silver: str, quarantine: str
) -> tuple[dict[str, Any], tuple[date, ...]]:
    """Incremental: add what the version's silver and quarantine don't have yet."""
    with _confs(lake.spark, MERGE_CONFS):
        return _merge_batch(lake, source, batch, silver, quarantine)


def _merge_batch(
    lake: Lake, source: StreamSource, batch: _Batch, silver: str, quarantine: str
) -> tuple[dict[str, Any], tuple[date, ...]]:
    batch_dates = _dates(batch.rows, source.partition)  # the first job on the rows
    new_rows = _add(
        lake,
        silver,
        source.schema,
        batch.rows,
        on=[source.key],
        partition=source.partition,
        sort_by=[source.key],
        dates=batch_dates,
    )
    reasons = _observation(source, "rejects")
    rejected_dates = _dates(batch.rejected.observe(reasons, *_by_reason()), source.partition)
    _add(
        lake,
        quarantine,
        source.quarantine_schema,
        batch.rejected,
        on=[SOURCE_FILE, SOURCE_LINE],
        partition=source.partition,
        sort_by=[SOURCE_FILE, SOURCE_LINE],
        dates=rejected_dates,
    )
    return _counts(batch, new_rows, reasons), tuple(d for d in batch_dates if d is not None)


def _counts(batch: _Batch, written: int, reasons: Observation) -> dict[str, Any]:
    read = observed_metrics(batch.lines, {"lines": 0})["lines"]
    every = observed_metrics(reasons, dict.fromkeys((code.value for code in ReasonCode), 0))
    quarantined = {code: n for code, n in sorted(every.items()) if n}
    return {
        "lines": read,
        "written": written,
        "duplicates": read - sum(quarantined.values()) - written,
        "quarantined": quarantined,
    }


def _add(
    lake: Lake,
    key: str,
    schema: StructType,
    batch: DataFrame,
    *,
    on: list[str],
    partition: str,
    sort_by: list[str],
    dates: list[date | None],
) -> int:
    """Add the batch's rows that aren't in the table yet; rewrite only the partitions they fall
    in, keeping those partitions' existing rows. Returns how many rows were added."""
    if not dates:
        return 0
    existing = lake.read_parquet(key, schema).where(_in(F.col(partition), dates))
    new = batch.join(existing.select(*on), on=on, how="left_anti").select(*schema.fieldNames())
    added = Observation(f"stream-added-{uuid.uuid4().hex}")
    gained = _dates(new.observe(added, F.count(F.lit(1)).alias("rows")), partition)
    if not gained:
        return 0
    keep = existing.where(_in(F.col(partition), gained))
    tasks = max(len(gained), lake.spark.sparkContext.defaultParallelism)  # about one per date
    lake.write_partitioned(keep.unionByName(new), key, [partition], sort_by, tasks=tasks)
    return int(observed_metrics(added, {"rows": 0})["rows"])


@contextmanager
def _confs(spark: SparkSession, confs: Mapping[str, str]) -> Iterator[None]:
    """Runtime SQL settings for the jobs planned inside, then whatever was there before.

    Settings are applied inside the `try`, and only the ones applied are put back: if Spark
    refuses one, those already set still come back, and the refused one is left alone.
    """
    before = {key: spark.conf.get(key, None) for key in confs}
    applied: list[str] = []
    try:
        for key, value in confs.items():
            spark.conf.set(key, value)
            applied.append(key)
        yield
    finally:
        for key in reversed(applied):
            previous = before[key]
            if previous is None:
                spark.conf.unset(key)
            else:
                spark.conf.set(key, previous)


def _observation(source: StreamSource, what: str) -> Observation:
    return Observation(f"{source.name}-{what}-{uuid.uuid4().hex}")


def _by_reason() -> list[Column]:
    return [F.count_if(F.col("reason_code") == code.value).alias(code.value) for code in ReasonCode]


def _dates(df: DataFrame, partition: str) -> list[date | None]:
    found = [row[0] for row in df.select(partition).distinct().collect()]
    return sorted(found, key=lambda d: (d is not None, d or date.min))


def _in(column: Column, dates: list[date | None]) -> Column:
    """`column` is one of `dates`, where a None matches a null partition."""
    known = [d for d in dates if d is not None]
    tests = [column.isin(*known)] if known else []
    if None in dates:
        tests.append(column.isNull())
    return reduce(lambda a, b: a | b, tests, F.lit(False))


def _write_touched(lake: Lake, source: StreamSource, record: RunRecord) -> None:
    """SPEC §9.1's record for gold, one file per source in the run's folder (ADR-0019 §9)."""
    lake.write_once_json(
        lake.paths.state("touched_partitions", record.run_id, f"{source.name}.json"),
        {
            "run_id": record.run_id,
            "source": source.name,
            "table": lake.paths.silver(source.table),
            "mode": record.mode,
            f"{source.partition}s": [d.isoformat() for d in record.touched],  # "event_dates"
        },
    )
