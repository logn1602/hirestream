"""gold.dim_employee: one row per version of an employee (SCD2; SPEC §10.2, §10.3, ADR-0026).

Built from `silver.hris_snapshots`, one row per (`snapshot_date`, `employee_id`) (ADR-0023):
1. `record_hash` is xxhash64 over the Type 2 attributes as JSON. The field names are part of the
   text, so a null can't make two different states hash alike.
2. A change is a row whose hash differs from the employee's previous row. A day the employee is
   missing from changes nothing: absence never closes a version, and a missing file leaves no gap.
3. A version starts on its row's `job_effective_date` when that is on or before the snapshot and
   after the current version's start, so a late export keeps its true date. Otherwise it starts
   on the snapshot date, and the date counts as clamped (SPEC's DQ warning). Each start depends
   on the one before it, so the starts are a fold over each employee's changes (`F.aggregate`),
   not a window function.
4. A first sighting starts on `hire_date` when that is on or before the snapshot, else on the
   snapshot date. A first sighting already terminated is split instead (ADR-0026, a deviation
   from step 5): an inferred version, active with the first snapshot's attributes, from
   `hire_date` to the day before `termination_date`, flagged `is_inferred`; then the version HRIS
   reported, from `termination_date`.
5. `effective_to` is the next version's start (exclusive); `9999-12-31` for the current one.
6. Type 1 attributes (`hire_date`, `email_hash`, `ats_candidate_id`) are the latest row's, on
   every version.
7. `role_start_date` is the day the employee's current role began, a role being a team, role
   family and level (ADR-0038). A version that changes any of the three starts a role on its
   `effective_from`. Any other version keeps the role start before it: a new manager, location
   or status, or a reorg that moves the whole team to another org. A first sighting takes its
   `job_effective_date` when that is between the hire and the snapshot: it is the day of the
   employee's last change, which the initial world sets to the current role's start (ADR-0004).
   Otherwise it takes its `effective_from`. A split takes `hire_date` for both versions.

`employee_sk` is xxhash64(`employee_id`, `effective_from`): the same on every rebuild, and one per
version, since an employee's starts strictly increase.

An incremental build reprocesses from a snapshot date `since` (step 8): it keeps the previous
versions first seen before `since`, which only rows before it decide, seeds each employee's fold
with the newest of them, and folds the rows from `since` on. `_first_seen_date`, the snapshot
that first showed a version, is what makes that cut possible. The seed carries its role and role
start, so the fold carries them on too. The result equals a full build of the same rows (tested).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import date
from typing import Final

from pyspark.sql import Column, DataFrame, Observation, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from hirestream.transforms.common import keys

TABLE: Final = "dim_employee"
KEY: Final = "employee_sk"
NATURAL: Final = "employee_id"
TYPE2: Final = (
    "org",
    "team",
    "role_family",
    "job_level",
    "manager_id",
    "location_city",
    "employment_status",
    "termination_date",
)
TYPE1: Final = ("hire_date", "email_hash", "ats_candidate_id")
ROLE: Final = ("team", "role_family", "job_level")  # a change to any of them starts a role
ROLE_START: Final = "role_start_date"
# Descriptive text: "unknown" in the unknown member. Ids and dates stay null there (ADR-0025).
TEXT: Final = ("org", "team", "role_family", "job_level", "location_city", "employment_status")
OPEN_END: Final = date(9999, 12, 31)
FIRST_SEEN: Final = "_first_seen_date"
ACTIVE: Final = "active"
TERMINATED: Final = "terminated"

SCHEMA: Final = StructType(
    [
        StructField(KEY, LongType(), False),
        StructField(NATURAL, StringType()),
        StructField("org", StringType()),
        StructField("team", StringType()),
        StructField("role_family", StringType()),
        StructField("job_level", StringType()),
        StructField("manager_id", StringType()),
        StructField("location_city", StringType()),
        StructField("employment_status", StringType()),  # active, leave, terminated
        StructField("termination_date", DateType()),
        StructField("hire_date", DateType()),
        StructField("email_hash", StringType()),
        StructField("ats_candidate_id", StringType()),
        StructField("effective_from", DateType()),
        StructField("effective_to", DateType()),  # exclusive; 9999-12-31 while current
        StructField("is_current", BooleanType()),
        StructField("version_number", IntegerType()),
        StructField("record_hash", LongType()),
        StructField("is_inferred", BooleanType()),  # not reported by HRIS (ADR-0026)
        StructField(FIRST_SEEN, DateType()),  # the snapshot that first showed it
        StructField(ROLE_START, DateType()),  # when the current role began (ADR-0038)
    ]
)
# What the fold reads from each change row, oldest first (array_sort orders by the first field).
CHANGE: Final = StructType(
    [
        StructField("snapshot_date", DateType()),
        StructField("is_seed", BooleanType()),
        StructField("seed_from", DateType()),
        StructField("seed_role_start", DateType()),
        StructField("job_effective_date", DateType()),
        *(SCHEMA[c] for c in TYPE2),
        StructField("hire_date", DateType()),
    ]
)
VERSION: Final = StructType(
    [
        *CHANGE.fields,
        StructField("effective_from", DateType()),
        StructField("clamped", BooleanType()),
        StructField("is_inferred", BooleanType()),
        StructField(ROLE_START, DateType()),
    ]
)


@dataclass(frozen=True)
class Built:
    table: DataFrame
    clamped: Observation  # starts clamped to their snapshot date, counted as the table is written


def build(
    snapshots: DataFrame,
    *,
    previous: DataFrame | None = None,
    since: date | None = None,
    tasks: int | None = None,
) -> Built:
    """Every version `snapshots` (silver.hris_snapshots) give, and the unknown member. With
    `previous` (the live dim_employee) and `since`, an incremental build: the previous versions
    first seen before `since`, plus the versions the rows from `since` on give. `tasks` spreads
    the comparison of each employee's rows over that many tasks, about one per snapshot date:
    in the session's few shuffle partitions, each sort held 1.8 M rows at full and ran the 1 GB
    heap out of memory merging its spills (ADR-0039)."""
    if (previous is None) != (since is None):
        raise ValueError("an incremental build needs both `previous` and `since`")
    rows = snapshots.select(
        NATURAL, "snapshot_date", "job_effective_date", *TYPE2, *TYPE1, record_hash()
    )
    kept = None
    fresh = rows
    if previous is not None and since is not None:
        kept = previous.where(F.col(NATURAL).isNotNull() & (F.col(FIRST_SEEN) < F.lit(since)))
        fresh = rows.where(F.col("snapshot_date") >= F.lit(since))
    clamped = Observation(f"dim_employee_clamped-{uuid.uuid4().hex}")
    new = (
        _changes(fresh, None if kept is None else _seeds(kept), tasks)
        .select(NATURAL, F.explode(_fold(F.col("changes"))).alias("v"))
        .select(
            NATURAL,
            *(F.col(f"v.{c}").alias(c) for c in TYPE2),
            F.col("v.effective_from").alias("effective_from"),
            F.col("v.is_inferred").alias("is_inferred"),
            F.col("v.snapshot_date").alias(FIRST_SEEN),
            F.col(f"v.{ROLE_START}").alias(ROLE_START),
            F.col("v.clamped").alias("clamped"),
        )
        .observe(clamped, F.count_if(F.col("clamped")).alias("clamped"))
        .drop("clamped")
    )
    if kept is not None:
        new = kept.select(*new.columns).unionByName(new)
    latest = rows.groupBy(NATURAL).agg(
        F.max_by(F.struct(*TYPE1), F.col("snapshot_date")).alias("t1")
    )
    order = Window.partitionBy(NATURAL).orderBy("effective_from")
    versions = (
        new.join(latest.select(NATURAL, "t1.*"), NATURAL, "left")
        .withColumn(
            "effective_to", F.coalesce(F.lead("effective_from").over(order), F.lit(OPEN_END))
        )
        .select(
            keys.surrogate(F.col(NATURAL), F.col("effective_from")).alias(KEY),
            NATURAL,
            *TYPE2,
            *TYPE1,
            "effective_from",
            "effective_to",
            (F.col("effective_to") == F.lit(OPEN_END)).alias("is_current"),
            F.row_number().over(order).alias("version_number"),
            record_hash(),
            "is_inferred",
            FIRST_SEEN,
            ROLE_START,
        )
    )
    spark = snapshots.sparkSession
    unknown = spark.createDataFrame([keys.unknown_row(SCHEMA, KEY, TEXT)], SCHEMA)
    return Built(unknown.unionByName(versions), clamped)


def record_hash() -> Column:
    """xxhash64 of the Type 2 attributes as JSON: the names are in the text, so a null in one
    attribute and a value in another can't hash like the reverse."""
    return F.xxhash64(F.to_json(F.struct(*TYPE2))).alias("record_hash")


def _seeds(kept: DataFrame) -> DataFrame:
    """Per employee, the newest kept version, standing in for the rows before `since`: the fold
    starts from its `effective_from` and role start, and the first newer row is a change if its
    hash differs."""
    newest = Window.partitionBy(NATURAL).orderBy(F.col("effective_from").desc())
    last = kept.withColumn("_n", F.row_number().over(newest)).where(F.col("_n") == 1)
    return last.select(
        NATURAL,
        F.col(FIRST_SEEN).alias("snapshot_date"),
        F.lit(None).cast(DateType()).alias("job_effective_date"),
        *(F.col(c) for c in TYPE2),
        F.lit(None).cast(DateType()).alias("hire_date"),
        F.col("record_hash"),
        F.lit(True).alias("is_seed"),
        F.col("effective_from").alias("seed_from"),
        F.col(ROLE_START).alias("seed_role_start"),
    )


def _changes(fresh: DataFrame, seeds: DataFrame | None, tasks: int | None = None) -> DataFrame:
    """Per employee, the rows whose hash differs from the row before (with the seed first, when
    there is one), as one array sorted by snapshot date. With `tasks`, the rows are shuffled by
    employee into that many tasks first; the window and the grouping reuse that shuffle."""
    rows = fresh.select(
        NATURAL,
        "snapshot_date",
        "job_effective_date",
        *TYPE2,
        "hire_date",
        "record_hash",
        F.lit(False).alias("is_seed"),
        F.lit(None).cast(DateType()).alias("seed_from"),
        F.lit(None).cast(DateType()).alias("seed_role_start"),
    )
    if seeds is not None:
        rows = rows.unionByName(seeds)
    if tasks is not None:
        rows = rows.repartition(tasks, NATURAL)
    before = F.lag("record_hash").over(Window.partitionBy(NATURAL).orderBy("snapshot_date"))
    marked = rows.withColumn("_before", before)
    changed = marked.where(
        F.col("is_seed") | F.col("_before").isNull() | (F.col("_before") != F.col("record_hash"))
    )
    element = F.struct(*(F.col(f.name) for f in CHANGE.fields))
    return changed.groupBy(NATURAL).agg(F.array_sort(F.collect_list(element)).alias("changes"))


def _fold(changes: Column) -> Column:
    """The versions an employee's change rows give, each with its start (steps 3 to 5) and its
    role start (step 7). The accumulator carries the last change's role and role start."""
    zero = F.struct(
        F.lit(None).cast(DateType()).alias("prev"),
        F.lit(None).cast(DateType()).alias("role_start"),
        *(F.lit(None).cast(StringType()).alias(c) for c in ROLE),
        F.array().cast(ArrayType(VERSION)).alias("out"),
    )

    def merge(acc: Column, c: Column) -> Column:
        prev = acc["prev"]
        first = prev.isNull()
        retro = c["job_effective_date"]
        usable = retro.isNotNull() & (retro <= c["snapshot_date"]) & (retro > prev)
        split = first & _terminated_on_sight(c)
        start = (
            F.when(c["is_seed"], c["seed_from"])
            .when(split, c["termination_date"])
            .when(first & (c["hire_date"] <= c["snapshot_date"]), c["hire_date"])
            .when(first, c["snapshot_date"])
            .when(usable, retro)
            .otherwise(c["snapshot_date"])
        )
        clamped = ~first & retro.isNotNull() & ~F.coalesce(usable, F.lit(False))
        same_role = F.lit(True)
        for name in ROLE:
            same_role = same_role & acc[name].eqNullSafe(c[name])
        role_start = (
            F.when(c["is_seed"], c["seed_role_start"])
            .when(split, c["hire_date"])
            .when(first & (c["hire_date"] <= retro) & (retro <= c["snapshot_date"]), retro)
            .when(first | ~same_role, start)
            .otherwise(acc["role_start"])
        )
        reported = _version(c, start, clamped, role_start, inferred=F.lit(False))
        inferred = _version(
            c,
            c["hire_date"],
            F.lit(False),
            role_start,
            inferred=F.lit(True),
            status=F.lit(ACTIVE),
            termination=F.lit(None).cast(DateType()),
        )
        out = (
            F.when(c["is_seed"], acc["out"])
            .when(split, F.concat(acc["out"], F.array(inferred, reported)))
            .otherwise(F.concat(acc["out"], F.array(reported)))
        )
        return F.struct(
            start.alias("prev"),
            role_start.alias("role_start"),
            *(c[name].alias(name) for name in ROLE),
            out.alias("out"),
        )

    return F.aggregate(changes, zero, merge, lambda acc: acc["out"])


def _terminated_on_sight(c: Column) -> Column:
    """A first row already terminated, with a termination after the hire and by the snapshot:
    the employee was active before it, which the inferred version records (ADR-0026)."""
    return (
        (c["employment_status"] == TERMINATED)
        & c["hire_date"].isNotNull()
        & c["termination_date"].isNotNull()
        & (c["hire_date"] < c["termination_date"])
        & (c["termination_date"] <= c["snapshot_date"])
    )


def _version(
    c: Column,
    start: Column,
    clamped: Column,
    role_start: Column,
    *,
    inferred: Column,
    status: Column | None = None,
    termination: Column | None = None,
) -> Column:
    """One version struct in VERSION's field order: the change row's fields, with the status
    and termination date replaced for an inferred version."""
    swap = {"employment_status": status, "termination_date": termination}
    fields = []
    for f in CHANGE.fields:
        replaced = swap.get(f.name)
        fields.append((c[f.name] if replaced is None else replaced).alias(f.name))
    return F.struct(
        *fields,
        start.alias("effective_from"),
        clamped.alias("clamped"),
        inferred.alias("is_inferred"),
        role_start.alias(ROLE_START),
    )
