"""gold.fct_employee_movement: one row per dim_employee version transition, plus a row for each
hire inside the observed window (SPEC §10.4, ADR-0026).

A transition's date is the new version's `effective_from`. Its type is the first that matches:
1. `termination`: the status becomes terminated.
2. `leave_start`, `leave_end`: the status goes from active to leave, or back. SPEC's list has no
   type for these; ADR-0026 adds them, here, because at dev no leave change ever shares a
   transition with a job change.
3. `reorg_move`: the org changes, and at least five people of the same team change org that day.
4. `internal_transfer`: an ATS internal hire, the employee's own, starts within 7 days of it.
   Each hire and each transition is matched once, to its closest partner, so a manager change a
   few days after a transfer stays a manager change.
5. `promotion` (the level number rises), `lateral_move` (org or team changes), `manager_change`,
   `location_change`.
6. `other`: none of these. The dev check fails if any transition lands here (ADR-0026).
A first version is a `new_hire` when it starts inside the window; the workforce present when the
data begins was hired before anyone watched, so it has no movement.
"""

from __future__ import annotations

from datetime import date
from typing import Final

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from hirestream.transforms.common import keys

TABLE: Final = "fct_employee_movement"
TYPES: Final = (
    "termination",
    "leave_start",
    "leave_end",
    "new_hire",
    "reorg_move",
    "internal_transfer",
    "promotion",
    "lateral_move",
    "manager_change",
    "location_change",
    "other",
)
REORG_MIN_MOVERS: Final = 5  # people of one team changing org on one day (SPEC §10.4)
INTERNAL_HIRE_DAYS: Final = 7  # an internal hire's start within this many days (SPEC §10.4)
# Compared between versions: (output name, dim_employee column).
ATTRIBUTES: Final = (
    ("org", "org"),
    ("team", "team"),
    ("job_level", "job_level"),
    ("manager_id", "manager_id"),
    ("location_city", "location_city"),
)
FLAGS: Final = (
    ("org_changed", "org"),
    ("team_changed", "team"),
    ("level_changed", "job_level"),
    ("manager_changed", "manager_id"),
    ("location_changed", "location_city"),
)

SCHEMA: Final = StructType(
    [
        StructField("employee_id", StringType(), False),
        StructField("movement_date_key", IntegerType(), False),
        StructField("movement_type", StringType(), False),
        *(
            StructField(f"{side}_{name}", StringType())
            for name, _ in ATTRIBUTES
            for side in ("from", "to")
        ),
        *(StructField(flag, BooleanType(), False) for flag, _ in FLAGS),
        StructField("via_internal_application", BooleanType(), False),
        StructField("application_id", StringType()),
        StructField("from_employee_sk", LongType()),  # null for a new hire
        StructField("to_employee_sk", LongType(), False),
    ]
)


def build(employees: DataFrame, internal_hires: DataFrame, window_start: date) -> DataFrame:
    """Movements from dim_employee's versions. `internal_hires` holds ATS internal hires as
    (employee_id, application_id, start_date); `window_start` is when the data begins."""
    real = employees.where(F.col("employee_id").isNotNull())
    order = Window.partitionBy("employee_id").orderBy("effective_from")
    before = F.struct(
        F.col("employee_sk"), F.col("employment_status"), *(F.col(c) for _, c in ATTRIBUTES)
    )
    paired = real.withColumn("_from", F.lag(before).over(order))
    moves = _transitions(paired.where(F.col("_from").isNotNull()), internal_hires)
    hires = paired.where(
        F.col("_from").isNull() & (F.col("effective_from") >= F.lit(window_start))
    ).select(
        "employee_id",
        keys.date_key(F.col("effective_from")).alias("movement_date_key"),
        F.lit("new_hire").alias("movement_type"),
        *_sides(to_only=True),
        *(F.lit(False).alias(flag) for flag, _ in FLAGS),
        F.lit(False).alias("via_internal_application"),
        F.lit(None).cast(StringType()).alias("application_id"),
        F.lit(None).cast(LongType()).alias("from_employee_sk"),
        F.col("employee_sk").alias("to_employee_sk"),
    )
    return moves.unionByName(hires).select(*SCHEMA.fieldNames())


def internal_hires(applications: DataFrame, offers: DataFrame, candidates: DataFrame) -> DataFrame:
    """ATS silver's internal hires: a hired application of an internal candidate, with its
    accepted offer's start date."""
    hired = applications.where(F.col("status") == "hired").select("application_id", "candidate_id")
    accepted = offers.where(F.col("status") == "accepted").select("application_id", "start_date")
    internal = candidates.where(F.col("is_internal") & F.col("employee_id").isNotNull()).select(
        "candidate_id", "employee_id"
    )
    return (
        hired.join(accepted, "application_id")
        .join(internal, "candidate_id")
        .select("employee_id", "application_id", "start_date")
    )


def _sides(*, to_only: bool = False) -> list[Column]:
    cols = []
    for name, column in ATTRIBUTES:
        source = F.lit(None).cast(StringType()) if to_only else F.col(f"_from.{column}")
        cols += [source.alias(f"from_{name}"), F.col(column).alias(f"to_{name}")]
    return cols


def _level(column: Column) -> Column:
    return F.regexp_extract(column, r"(\d+)", 1).try_cast(IntegerType())


def _transitions(pairs: DataFrame, hires: DataFrame) -> DataFrame:
    changed = {flag: ~F.col(f"_from.{column}").eqNullSafe(F.col(column)) for flag, column in FLAGS}
    flagged = pairs.select("*", *(expr.alias(flag) for flag, expr in changed.items()))
    team_day = Window.partitionBy(F.col("_from.org"), F.col("_from.team"), F.col("effective_from"))
    flagged = flagged.withColumn(
        "_movers", F.sum(F.col("org_changed").cast(IntegerType())).over(team_day)
    )
    matched = _match(flagged, hires)
    was, now = F.col("_from.employment_status"), F.col("employment_status")
    kind = (
        F.when((now == "terminated") & (was != "terminated"), "termination")
        .when((was == "active") & (now == "leave"), "leave_start")
        .when((was == "leave") & (now == "active"), "leave_end")
        .when(F.col("org_changed") & (F.col("_movers") >= REORG_MIN_MOVERS), "reorg_move")
        .when(F.col("application_id").isNotNull(), "internal_transfer")
        .when(_level(F.col("job_level")) > _level(F.col("_from.job_level")), "promotion")
        .when(F.col("org_changed") | F.col("team_changed"), "lateral_move")
        .when(F.col("manager_changed"), "manager_change")
        .when(F.col("location_changed"), "location_change")
        .otherwise("other")
    )
    return matched.select(
        "employee_id",
        keys.date_key(F.col("effective_from")).alias("movement_date_key"),
        kind.alias("movement_type"),
        *_sides(),
        *(F.col(flag) for flag, _ in FLAGS),
        F.col("application_id").isNotNull().alias("via_internal_application"),
        "application_id",
        F.col("_from.employee_sk").alias("from_employee_sk"),
        F.col("employee_sk").alias("to_employee_sk"),
    )


def _match(moves: DataFrame, hires: DataFrame) -> DataFrame:
    """Each transition with the ATS internal hire it stands for, if any: within the window of
    days, and each the other's closest (ties: the earlier start, then the lower id)."""
    gap = F.abs(F.datediff(F.col("start_date"), F.col("effective_from")))
    near = (
        moves.select("employee_id", "employee_sk", "effective_from")
        .join(hires, "employee_id")
        .where(gap <= INTERNAL_HIRE_DAYS)
        .withColumn("_gap", gap)
    )
    per_move = Window.partitionBy("employee_sk").orderBy("_gap", "start_date", "application_id")
    per_hire = Window.partitionBy("application_id").orderBy("_gap", "effective_from")
    best = (
        near.withColumn("_m", F.row_number().over(per_move))
        .withColumn("_h", F.row_number().over(per_hire))
        .where((F.col("_m") == 1) & (F.col("_h") == 1))
        .select("employee_sk", "application_id")
    )
    return moves.join(best, "employee_sk", "left")
