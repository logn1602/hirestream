"""HRIS silver: `silver.hris_snapshots`, one row per (`snapshot_date`, `employee_id`)
(SPEC §9.2, ADR-0023).

The HRIS lands one CSV per snapshot date (SPEC §7.5): `bronze/hris/snapshot_date=D/
employees_YYYYMMDD.csv.gz`. A correction for the same date lands beside it as a new revision,
`employees_YYYYMMDD_r2.csv.gz` and so on, and replaces the earlier file entirely for that date.
The file that was replaced stays in bronze, which is append-only, and the run record lists it.

Each data row is checked on its own, and the first failure in `HRIS_PRECEDENCE` sends it to
quarantine:
- MALFORMED_ROW: its fields don't line up with the header (too few, too many, or a stray quote).
  Checked explicitly: Spark's CSV parser fills missing fields with nulls and drops extra ones
  without a word.
- MISSING_REQUIRED_FIELD: no `snapshot_date`, `employee_id` or `employment_status`.
- INVALID_ENUM: `employment_status` isn't active, leave or terminated.
- UNPARSEABLE_TIMESTAMP: a date that is present but isn't `yyyy-MM-dd`.
- SNAPSHOT_DATE_MISMATCH: the row's `snapshot_date` isn't the date its file is filed under.
Then, among the rows that pass, within one file: identical copies of an employee collapse into
the first, and copies that differ are all quarantined as CONFLICTING_DUPLICATE. Silver never
guesses which copy is right, so that employee is missing from that date (S-HR-03 reports it).

Headers are read per file: the alias map turns `mgr_id` back into `manager_id`, and columns it
doesn't know are left out of the table and named in the run record (S-HR-05). Names are dropped
and `work_email` becomes `email_hash` (ADR-0022). Quarantined rows keep no raw line, since it
holds names and an email: `_source_file` and `_source_line` point at it in bronze.

The table, quarantine and records are versioned together (`versions`, ADR-0024). A run, in order:
1. If the live version holds its record, it already finished: make sure its touched file
   exists, and stop.
2. Check the salt, then choose the version to write: a new one, named after the run, for bulk
   or before the first publish; the live one otherwise. A new version is emptied first.
3. List all of bronze/hris (a few hundred files at most) and stop if a file a record lists has
   changed in place. New files are those no record lists; their dates are the touched dates. An
   incremental run takes only the dates before its as-of: a snapshot is taken at the end of its
   day, so a file for a later date can't have landed yet. A backfilled lake holds every date of
   its window, and a run for its first day would otherwise read them all (ADR-0049). A bulk run
   reads every date, as a stream's bulk run reads every hour.
4. For each touched date, read only its latest revision, and rebuild that date's partitions of
   the table and quarantine from it.
5. Write the record (files, superseded files, counts, headers) into the version; publish a new
   version, the commit point of a bulk run, and delete the versions before the one it
   replaced; then the touched file.
Each partition is a function of one file, so a retry after a crash rebuilds the same partitions,
and incremental runs agree with a bulk one. A bulk run that fails before publishing leaves the
old version live.
"""

from __future__ import annotations

import csv
import re
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from functools import reduce
from typing import Any, Final

from pyspark.sql import Column, DataFrame, Observation, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from hirestream.transforms.common import manifest, pii, versions
from hirestream.transforms.common.lake import FileInfo, Lake
from hirestream.transforms.common.lineage import (
    ARRIVAL_TS,
    INGESTED_AT,
    RUN_ID,
    SOURCE_FILE,
    SOURCE_LINE,
    RunContext,
    with_run_lineage,
)
from hirestream.transforms.common.manifest import (
    MODES,
    BronzeChangedError,
    Mode,
    RunRecord,
    record_key,
)
from hirestream.transforms.common.observed import observed_metrics
from hirestream.transforms.common.pii import PiiKey
from hirestream.transforms.common.quarantine import (
    HRIS_PRECEDENCE,
    QUARANTINE_SCHEMA,
    ReasonCode,
)
from hirestream.transforms.common.stream import Check, first_reason, flagged

SOURCE: Final = "hris"
TABLE: Final = "hris_snapshots"
PARTITION: Final = "snapshot_date"
COLUMNS: Final = (  # SPEC §7.5, in the export's order; a test keeps it equal to the generator's
    "snapshot_date", "employee_id", "first_name", "last_name", "work_email", "hire_date", "org",
    "team", "role_family", "job_level", "manager_id", "location_city", "employment_status",
    "termination_date", "job_effective_date", "ats_candidate_id",
)  # fmt: skip
ALIASES: Final[Mapping[str, str]] = {"mgr_id": "manager_id"}  # header name -> column (ADR-0005)
STATUSES: Final = ("active", "leave", "terminated")
DATES: Final = ("snapshot_date", "hire_date", "termination_date", "job_effective_date")
REQUIRED: Final = ("snapshot_date", "employee_id", "employment_status")
DROPPED: Final = ("first_name", "last_name", "work_email")  # SPEC §9.1; the email is hashed
EMAIL_HASH: Final = "email_hash"
EMPLOYEE_ID: Final = "employee_id"
DATE_FORMAT: Final = "yyyy-MM-dd"
RECORD_VERSION: Final = 1
_KEY = re.compile(
    r"^bronze/hris/snapshot_date=(?P<day>[0-9]{4}-[0-9]{2}-[0-9]{2})"
    r"/employees_(?P<stamp>[0-9]{8})(?:_r(?P<revision>[0-9]+))?\.csv\.gz$"
)
# One CSV field after the start or a comma: quoted (doubled quotes inside) or bare.
_FIELD: Final = r'(?:^|,)("(?:[^"]|"")*"|[^,"]*)'
_FOLDER: Final = r"^bronze/hris/snapshot_date=([0-9]{4}-[0-9]{2}-[0-9]{2})/"
_DAY: Final = "_file_day"  # the date the row's file is filed under
_CODE: Final = "_reason_code"
_DETAIL: Final = "_reason_detail"

SCHEMA: Final = StructType(
    [
        StructField(EMPLOYEE_ID, StringType(), False),
        StructField(EMAIL_HASH, StringType(), True),  # null when the email is blank
        StructField("hire_date", DateType(), True),
        StructField("org", StringType(), True),
        StructField("team", StringType(), True),
        StructField("role_family", StringType(), True),
        StructField("job_level", StringType(), True),
        StructField("manager_id", StringType(), True),
        StructField("location_city", StringType(), True),
        StructField("employment_status", StringType(), False),
        StructField("termination_date", DateType(), True),
        StructField("job_effective_date", DateType(), True),
        StructField("ats_candidate_id", StringType(), True),
        StructField(SOURCE_FILE, StringType(), False),
        StructField(SOURCE_LINE, IntegerType(), False),
        StructField(ARRIVAL_TS, TimestampType(), False),
        StructField(RUN_ID, StringType(), False),
        StructField(INGESTED_AT, TimestampType(), False),
        StructField(PARTITION, DateType(), False),
    ]
)
QUARANTINE: Final = StructType(
    [
        *QUARANTINE_SCHEMA.fields,  # raw_line stays null: it holds names and an email
        StructField(EMPLOYEE_ID, StringType()),  # as written, when the row has one
        StructField(PARTITION, DateType(), False),  # the file's date, never the row's
    ]
)


class HrisSilverError(RuntimeError):
    """HRIS silver can't run: a file outside the layout, or a latest revision that has no usable
    header. Land a corrected revision for that date, which supersedes it."""


@dataclass(frozen=True)
class SnapshotFile:
    """One bronze HRIS file: the date it is filed under and its revision (1 for the original)."""

    info: FileInfo
    day: date
    revision: int

    @classmethod
    def parse(cls, info: FileInfo) -> SnapshotFile:
        match = _KEY.match(info.key)
        if match is None:
            raise HrisSilverError(
                f"unexpected HRIS file {info.key!r}: want bronze/hris/snapshot_date=YYYY-MM-DD/"
                "employees_YYYYMMDD.csv.gz, or employees_YYYYMMDD_rN.csv.gz (N >= 2) for a "
                "correction"
            )
        day = date.fromisoformat(match["day"])
        if match["stamp"] != f"{day:%Y%m%d}":
            raise HrisSilverError(f"{info.key!r}: the file name's date isn't its folder's")
        revision = int(match["revision"]) if match["revision"] else 1
        if match["revision"] is not None and (revision < 2 or match["revision"].startswith("0")):
            raise HrisSilverError(f"{info.key!r}: a correction's revision is 2 or more")
        return cls(info, day, revision)


@dataclass(frozen=True)
class Header:
    """A file's header, mapped to the export's columns."""

    names: tuple[str, ...]  # as written

    @classmethod
    def parse(cls, line: str) -> Header:
        return cls(tuple(name.strip() for name in next(csv.reader([line]))))

    @property
    def columns(self) -> tuple[str | None, ...]:
        """Each position's column after the alias map, or None for a name silver doesn't know."""
        mapped = tuple(ALIASES.get(name, name) for name in self.names)
        return tuple(name if name in COLUMNS else None for name in mapped)

    @property
    def unknown(self) -> tuple[str, ...]:
        return tuple(n for n, c in zip(self.names, self.columns, strict=True) if c is None)

    @property
    def missing(self) -> tuple[str, ...]:
        return tuple(c for c in COLUMNS if c not in self.columns)

    @property
    def renamed(self) -> dict[str, str]:
        return {n: ALIASES[n] for n in self.names if n in ALIASES}

    def problem(self) -> str | None:
        """Why no row of this file can be read, or None."""
        found = [c for c in self.columns if c is not None]
        if repeated := sorted({c for c in found if found.count(c) > 1}):
            return f"the header names {', '.join(repeated)} more than once (after the alias map)"
        return None

    def to_json(self) -> dict[str, Any]:
        return {"unknown": list(self.unknown), "missing": list(self.missing),
                "renamed": self.renamed}  # fmt: skip


@dataclass(frozen=True)
class HrisSilverRun:
    record: RunRecord
    superseded: tuple[str, ...]  # files of the touched dates a later revision replaced
    skipped: bool  # the run had already finished: nothing was done
    version: str | None = None  # the version the run wrote into (or found it had, if skipped)
    published: bool = False  # the run published that version: it was new


def run(
    lake: Lake, key: PiiKey, run_context: RunContext, *, mode: Mode, as_of: datetime
) -> HrisSilverRun:
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}, got {mode!r}")
    silver, quarantine, manifests = all_roots = roots(lake)
    live = versions.live(lake, SOURCE)
    if live is not None:
        committed = record_key(live.key(manifests), run_context.run_id)
        if lake.exists(committed):
            data = lake.read_json(committed)
            record = RunRecord.from_json(data)
            _write_touched(lake, record)
            superseded = tuple(data["superseded"])
            return HrisSilverRun(record, superseded, skipped=True, version=live.name)
    pii.register(lake, key)  # before anything is deleted or written
    if mode != "bulk" and live is None:
        versions.require_versioned(lake, all_roots)  # an older lake: only bulk can start over
    version = versions.target(lake, all_roots, run_context.run_id, live, new=mode == "bulk")
    files = [SnapshotFile.parse(f) for f in lake.list_files(lake.paths.bronze(SOURCE))]
    seen = manifest.processed(lake, version.key(manifests))
    if changed := [f.info.key for f in files if f.info.key in seen and seen[f.info.key] != f.info]:
        raise BronzeChangedError(
            f"{len(changed)} processed HRIS file(s) changed in place, e.g. {changed[0]!r}: "
            "bronze is append-only, and a correction is a new revision; rebuild with --mode bulk"
        )
    due = as_of.astimezone(UTC).date()  # an incremental run's dates end before it (ADR-0049)
    new = [f for f in files if f.info.key not in seen and (mode == "bulk" or f.day < due)]
    touched = sorted({f.day for f in new})
    latest = {f.day: f for f in sorted(files, key=lambda f: f.revision) if f.day in touched}
    read = [latest[day] for day in touched]
    superseded = tuple(sorted(f.info.key for f in files if f.day in touched and f not in read))
    keys = (version.key(silver), version.key(quarantine))
    counts, headers = _rebuild(lake, key, run_context, read, *keys) if read else _nothing()
    record = RunRecord(
        run_id=run_context.run_id,
        source=SOURCE,
        mode=mode,
        as_of=as_of,
        objects=tuple(f.info for f in new),
        counts={"files": len(new), "files_read": len(read), **counts},
        touched=tuple(touched),
    )
    lake.write_new_json(  # the commit point in a live version; the publish below in a new one
        record_key(version.key(manifests), run_context.run_id),
        {
            **record.to_json(),
            "version": RECORD_VERSION,
            "read": [f.info.key for f in read],
            "superseded": list(superseded),
            "headers": {k: h.to_json() for k, h in headers.items()},
        },
    )
    published = version != live
    if published:
        versions.publish(lake, SOURCE, version, replacing=live)
        versions.prune(lake, all_roots, keep=(version, live))
    _write_touched(lake, record)
    return HrisSilverRun(
        record, superseded, skipped=False, version=version.name, published=published
    )


def roots(lake: Lake) -> tuple[str, str, str]:
    """The folders HRIS's versions live in: its silver table, quarantine and manifest."""
    return (
        lake.paths.silver(TABLE),
        lake.paths.quarantine(SOURCE),
        manifest.manifest_root(lake, SOURCE),
    )


def _nothing() -> tuple[dict[str, Any], dict[str, Header]]:
    return {"lines": 0, "written": 0, "collapsed": 0, "quarantined": {}}, {}


def _rebuild(
    lake: Lake,
    key: PiiKey,
    run_context: RunContext,
    read: Sequence[SnapshotFile],
    silver: str,
    quarantine: str,
) -> tuple[dict[str, Any], dict[str, Header]]:
    """Rebuild the touched dates' partitions of the version's table and quarantine."""
    # Nothing is cached: caching the raw lines, or the rows built from them, ran a 1 GB heap
    # out of memory at dev (ADR-0023). The lines are read twice (headers, then rows), and the
    # rows and rejects are counted by the writes themselves, as observed metrics.
    lines = lake.read_lines([f.info.key for f in read])
    headers, data_lines = _headers(lines, read)
    rows, rejected = build(lines, headers, key, run_context)
    written = Observation(f"hris-rows-{uuid.uuid4().hex}")
    reasons = Observation(f"hris-rejects-{uuid.uuid4().hex}")
    by_reason = [F.count_if(F.col("reason_code") == c.value).alias(c.value) for c in ReasonCode]
    for day in sorted({f.day for f in read}):  # a date may end up with no rows at all
        lake.delete_tree(f"{silver}/{PARTITION}={day}")
        lake.delete_tree(f"{quarantine}/{PARTITION}={day}")
    tasks = max(len(read), lake.spark.sparkContext.defaultParallelism)  # about one per date
    lake.write_partitioned(
        rows.observe(written, F.count(F.lit(1)).alias("rows")),
        silver,
        [PARTITION],
        [EMPLOYEE_ID],
        tasks=tasks,
    )
    lake.write_partitioned(
        rejected.observe(reasons, *by_reason),
        quarantine,
        [PARTITION],
        [SOURCE_FILE, SOURCE_LINE],
    )
    rows_written = int(observed_metrics(written, {"rows": 0})["rows"])
    every = observed_metrics(reasons, dict.fromkeys((c.value for c in ReasonCode), 0))
    quarantined = {c: int(n) for c, n in every.items() if n}
    counts = {
        "lines": data_lines,
        "written": rows_written,
        "collapsed": data_lines - rows_written - sum(quarantined.values()),
        "quarantined": quarantined,
    }
    return counts, headers


def _headers(lines: DataFrame, read: Sequence[SnapshotFile]) -> tuple[dict[str, Header], int]:
    """Each file's header (its first line), checked, and the number of data lines in all: one
    aggregate, collected as a row per file."""
    per_file = (
        lines.groupBy(SOURCE_FILE)
        .agg(
            F.max_by("value", F.col(SOURCE_LINE) == 1).alias("header"),
            F.max(SOURCE_LINE).alias("lines"),
        )
        .collect()
    )
    headers = {r[SOURCE_FILE]: Header.parse(r["header"]) for r in per_file if r["header"]}
    for f in read:
        header = headers.get(f.info.key)
        why = "it has no header" if header is None else header.problem()
        if why is not None:
            raise HrisSilverError(
                f"{f.info.key}: {why}. It is the latest revision for {f.day}, so silver can't "
                "build that date; land a corrected revision (RUNBOOK: HRIS silver)"
            )
    return headers, sum(int(r["lines"]) - 1 for r in per_file)


def build(
    lines: DataFrame,
    headers: Mapping[str, Header],
    key: PiiKey,
    run_context: RunContext,
) -> tuple[DataFrame, DataFrame]:
    """(silver rows, quarantine rows) from `Lake.read_lines` output of whole files, given each
    file's header. Files must be one per date."""
    distinct = sorted(set(headers.values()), key=lambda h: h.names)
    data = lines.where(F.col(SOURCE_LINE) > 1).withColumn(_DAY, _filed_under(F.col(SOURCE_FILE)))
    # Each header's rows are parsed with that header's own field count and order. The groups
    # are an `isin` on file keys and the date comes from the key, not a join: a join gave the
    # optimizer a condition to push the row checks into, where they ran interpreted (ADR-0023).
    groups = [sorted(k for k, h in headers.items() if h == header) for header in distinct]
    parsed = reduce(
        DataFrame.unionByName,
        (
            _parse(data.where(F.col(SOURCE_FILE).isin(*keys)), header)
            for keys, header in zip(groups, distinct, strict=True)
        ),
    )
    code, detail = first_reason(_checks(), HRIS_PRECEDENCE)
    classified = parsed.withColumns({_CODE: code, _DETAIL: detail})
    marked = _duplicates(classified, partitions=len(headers))
    # Every filter sits above the window. Spark pushes a filter below a projection by
    # substituting its expressions, and the field split then ran once per column that a check
    # used (41 times in the plan, now 4) instead of once; a filter can't pass a window.
    passed = F.col(_CODE).isNull()
    rows = marked.where(passed & (F.col("_versions") == 1) & (F.col("_first") == 1))
    conflict = F.concat(
        F.lit("copies of this employee differ in this file: "),
        F.col("_copies").cast("string"),
        F.lit(" rows, "),
        F.col("_versions").cast("string"),
        F.lit(" versions"),
    )
    rejected = marked.where(~passed | (F.col("_versions") > 1)).withColumns(
        {
            _CODE: F.coalesce(F.col(_CODE), F.lit(ReasonCode.CONFLICTING_DUPLICATE.value)),
            _DETAIL: F.when(passed, conflict).otherwise(F.col(_DETAIL)),
        }
    )
    return _to_silver(rows, key, run_context), _to_quarantine(rejected, run_context)


def _filed_under(key: Column) -> Column:
    """The snapshot date a file is filed under, from its key (`SnapshotFile` checked the key)."""
    return F.to_date(F.regexp_extract(key, _FOLDER, 1))


def split_fields(line: Column) -> tuple[Column, Column]:
    """(fields, well_formed) of a CSV line as the export writes it: Python's `csv`, minimal
    quoting, doubled quotes inside a quoted field. A line is well formed exactly when its fields,
    joined back with commas, are the line: a quote outside a quoted field, or one never closed,
    leaves characters no field matched. Fields are unquoted; an empty one is null.

    A regular expression rather than `from_csv`: the optimizer prunes `from_csv` to one field
    per use, so a row was parsed once per column, each parse allocating a 1 M-character buffer,
    and permissive parsing hides short and long rows anyway (ADR-0023)."""
    raw = F.regexp_extract_all(line, F.lit(_FIELD), 1)
    well_formed = F.array_join(raw, ",") == line
    unquoted = F.transform(
        raw,
        lambda f: F.nullif(
            F.when(
                f.startswith('"'),
                F.replace(F.substring(f, F.lit(2), F.length(f) - 2), F.lit('""'), F.lit('"')),
            ).otherwise(f),
            F.lit(""),
        ),
    )
    return unquoted, well_formed


def _parse(data: DataFrame, header: Header) -> DataFrame:
    """One header's rows: the raw strings of each export column (null for a column the header
    lacks), the date ones typed, plus the field count and whether the line is well formed."""
    fields, well_formed = split_fields(F.col("value"))
    position = {c: i for i, c in enumerate(header.columns) if c is not None}
    split = data.select(
        SOURCE_FILE,
        SOURCE_LINE,
        ARRIVAL_TS,
        _DAY,
        fields.alias("_f"),
        well_formed.alias("_well_formed"),
    )
    # `get`, not `[]`: a short row has fewer fields than its header, and ANSI mode raises on an
    # index past the end. MALFORMED_ROW quarantines it; its missing fields are just null here.
    raw = {
        c: (F.get("_f", position[c]) if c in position else F.lit(None).cast("string"))
        for c in COLUMNS
    }
    return split.select(
        SOURCE_FILE,
        SOURCE_LINE,
        ARRIVAL_TS,
        _DAY,
        F.size("_f").alias("_fields"),
        (~F.col("_well_formed")).alias("_stray_quote"),
        F.lit(len(header.names)).alias("_width"),
        *(raw[c].alias(c) for c in COLUMNS),
        *(F.try_to_date(raw[c], DATE_FORMAT).alias(f"_{c}") for c in DATES),
    )


def _checks() -> dict[ReasonCode, Check]:
    missing = flagged((F.col(c).isNull(), F.lit(c)) for c in REQUIRED)
    bad_dates = flagged(
        (F.col(c).isNotNull() & F.col(f"_{c}").isNull(), F.concat(F.lit(f"{c}="), F.col(c)))
        for c in DATES
    )
    return {
        ReasonCode.MALFORMED_ROW: (
            F.col("_stray_quote") | (F.col("_fields") != F.col("_width")),
            F.when(
                F.col("_stray_quote"), F.lit("a quote outside a quoted field, or never closed")
            ).otherwise(
                F.format_string("%d fields; the header has %d", F.col("_fields"), F.col("_width"))
            ),
        ),
        ReasonCode.MISSING_REQUIRED_FIELD: (
            F.size(missing) > 0,
            F.concat(F.lit("missing: "), F.array_join(missing, ", ")),
        ),
        ReasonCode.INVALID_ENUM: (
            ~F.col("employment_status").isin(*STATUSES),
            F.concat(F.lit("employment_status="), F.col("employment_status")),
        ),
        ReasonCode.UNPARSEABLE_TIMESTAMP: (
            F.size(bad_dates) > 0,
            F.concat(F.lit(f"not {DATE_FORMAT}: "), F.array_join(bad_dates, ", ")),
        ),
        ReasonCode.SNAPSHOT_DATE_MISMATCH: (
            F.col(f"_{PARTITION}") != F.col(_DAY),
            F.concat(
                F.lit("snapshot_date="),
                F.col(PARTITION),
                F.lit(" in a file filed under "),
                F.col(_DAY).cast("string"),
            ),
        ),
    }


def _duplicates(classified: DataFrame, partitions: int) -> DataFrame:
    """Marks each row with, among the rows of its employee and file that passed every check:
    `_copies` (how many), `_versions` (how many distinct ones) and `_first` (1 on the first line
    of them). Identical copies keep only `_first`; when copies differ, all go to quarantine."""
    passed = F.col(_CODE).isNull()
    version = F.when(passed, F.xxhash64(F.to_json(F.struct(*COLUMNS))))
    employee = Window.partitionBy(SOURCE_FILE, EMPLOYEE_ID)
    # The window gets its own exchange, about one partition per file, so each task sorts about
    # one day's employees in memory. Reusing read_lines' partitioning put the window's sort in
    # one task with other work, and 8 partitions of 1.8 M rows at full spilled into so many files
    # that the buffers for merging them ran a 1 GB heap out of memory (ADR-0023).
    spread = max(partitions, classified.sparkSession.sparkContext.defaultParallelism)
    return classified.repartition(spread, SOURCE_FILE, EMPLOYEE_ID).withColumns(
        {
            "_copies": F.count(version).over(employee),
            "_versions": F.size(F.collect_set(version).over(employee)),
            # Rows that passed sort first, so the first of them by line is number 1.
            "_first": F.row_number().over(employee.orderBy(~passed, SOURCE_LINE)),
        }
    )


def _to_silver(rows: DataFrame, key: PiiKey, run_context: RunContext) -> DataFrame:
    typed = rows.withColumns({c: F.col(f"_{c}") for c in DATES}).withColumn(
        EMAIL_HASH, key.email_hash(F.col("work_email"))
    )
    return with_run_lineage(typed, run_context).select(*SCHEMA.fieldNames())


def _to_quarantine(rejected: DataFrame, run_context: RunContext) -> DataFrame:
    out = rejected.select(
        F.lit(None).cast("string").alias("raw_line"),
        F.col(_CODE).alias("reason_code"),
        F.col(_DETAIL).alias("reason_detail"),
        SOURCE_FILE,
        SOURCE_LINE,
        ARRIVAL_TS,
        F.lit(run_context.run_id).alias(RUN_ID),
        EMPLOYEE_ID,
        F.col(_DAY).alias(PARTITION),
    )
    return out.select(*QUARANTINE.fieldNames())


def _write_touched(lake: Lake, record: RunRecord) -> None:
    """SPEC §9.1's record for gold, in the stream sources' shape (ADR-0019 §9): the snapshot
    dates whose partitions this run rebuilt."""
    lake.write_once_json(
        lake.paths.state("touched_partitions", record.run_id, f"{SOURCE}.json"),
        {
            "run_id": record.run_id,
            "source": SOURCE,
            "table": lake.paths.silver(TABLE),
            "mode": record.mode,
            "snapshot_dates": [d.isoformat() for d in record.touched],
        },
    )
