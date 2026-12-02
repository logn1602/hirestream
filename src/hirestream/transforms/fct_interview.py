"""gold.fct_interview: one row per (interview, interviewer) (SPEC §10.4, ADR-0028).

Built from scheduling silver, each interview's events in order (`event_ts`, then `event_id`):
- **Grain:** an interview's interviewers and application come from its newest
  `interview_scheduled`. A panel gives a row per panelist, each with its own feedback: the grain
  that lets schema v2's interviewer arrays explode cleanly. An interview whose scheduled event
  silver never received has neither, so it has no rows.
- **Start:** `original_scheduled_start_utc` comes from that event; `scheduled_start_utc` is the
  newest reschedule's new start, else the original; `reschedule_count` counts the reschedules;
  `start_tz_inferred` is the flag of the event that set the final start.
- **Status:** `final_status` follows the newest of scheduled, rescheduled, completed, cancelled
  and no-show, so a reschedule after a no-show is scheduled again. `completed_at_utc` is the
  completion's `actual_end_utc`, the moment feedback latency counts from.
- **Feedback,** per interviewer: the submission's time; the newest update's recommendation, else
  the submission's; latency in hours from the end to the submission (2 decimals). For a completed
  interview: within 24 h and 48 h (false while there is none), and missing once 7 days have passed
  by the newest event in the data. Null for an interview that hasn't completed.
- **Load:** `interviewer_weekly_load` counts the interviewer's rows in the UTC ISO week (Monday
  start) of the final start, cancelled ones excluded; `is_overloaded` when it is above the soft
  cap. The generator labels HT1's latencies the same way.
- **Keys:** `interviewer_employee_sk` is the dim_employee version in effect on the final start's
  date (`effective_from <= day < effective_to`), resolved here so warehouse joins stay equi-joins;
  `requisition_sk` hashes the scheduled event's `req_id` and `candidate_sk` the application's
  candidate. Each is -1 when its natural key isn't there.
"""

from __future__ import annotations

from typing import Final

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from hirestream.transforms.common import keys

TABLE: Final = "fct_interview"
STATUSES: Final = (
    "scheduled",
    "completed",
    "cancelled",
    "no_show_candidate",
    "no_show_interviewer",
)
MISSING_AFTER_DAYS: Final = 7  # feedback still absent this long after the end (SPEC §10.4)
SECONDS_AN_HOUR: Final = 3_600

SCHEMA: Final = StructType(
    [
        StructField("interview_id", StringType(), False),
        StructField("interviewer_employee_sk", LongType(), False),
        StructField("interviewer_employee_id", StringType(), False),
        StructField("application_id", StringType()),
        StructField("requisition_sk", LongType(), False),
        StructField("candidate_sk", LongType(), False),
        StructField("interview_type", StringType()),
        StructField("loop_id", StringType()),
        StructField("session_index", LongType()),
        StructField("interview_format", StringType()),
        StructField("original_scheduled_start_utc", TimestampType()),
        StructField("scheduled_start_utc", TimestampType()),
        StructField("scheduled_date_key", IntegerType()),
        StructField("reschedule_count", IntegerType(), False),
        StructField("final_status", StringType(), False),
        StructField("completed_at_utc", TimestampType()),
        StructField("feedback_submitted_at_utc", TimestampType()),
        StructField("feedback_latency_hours", DoubleType()),
        StructField("feedback_within_24h", BooleanType()),
        StructField("feedback_within_48h", BooleanType()),
        StructField("feedback_missing", BooleanType()),
        StructField("recommendation", StringType()),
        StructField("recommendation_updated", BooleanType(), False),
        StructField("interviewer_weekly_load", IntegerType(), False),
        StructField("is_overloaded", BooleanType(), False),
        StructField("start_tz_inferred", BooleanType()),
    ]
)


def build(
    events: DataFrame,
    employees: DataFrame,
    applications: DataFrame,
    candidates: DataFrame,
    requisitions: DataFrame,
    soft_cap: int,
) -> DataFrame:
    """Every (interview, interviewer) row. `events` is scheduling silver, `employees` the live
    dim_employee, the rest ATS silver; `soft_cap` the weekly load above which an interviewer is
    overloaded."""
    interviews = _interviews(events)
    rows = interviews.select(
        "*", F.explode(F.array_distinct("interviewer_ids")).alias("interviewer_employee_id")
    ).drop("interviewer_ids")
    feedback = _feedback(events)
    newest = events.agg(F.max("event_ts").alias("_as_of"))  # one row: what "now" is in the data
    owners = applications.select("application_id", "candidate_id")
    known_candidates = candidates.select("candidate_id", F.lit(True).alias("_candidate"))
    known_requisitions = requisitions.select(
        F.col("req_id").alias("_req"), F.lit(True).alias("_requisition")
    )
    joined = (
        rows.join(feedback, ["interview_id", "interviewer_employee_id"], "left")
        .crossJoin(F.broadcast(newest))
        .join(owners, "application_id", "left")
        .join(known_candidates, "candidate_id", "left")
        .join(known_requisitions, F.col("req_id") == F.col("_req"), "left")
    )
    completed = F.col("final_status") == "completed"
    latency = F.round(
        (F.unix_seconds("feedback_submitted_at_utc") - F.unix_seconds("completed_at_utc"))
        / SECONDS_AN_HOUR,
        2,
    ).cast(DoubleType())
    overdue = F.col("_as_of") >= F.col("completed_at_utc") + F.expr(
        f"INTERVAL {MISSING_AFTER_DAYS} DAYS"
    )
    built = joined.select(
        "interview_id",
        "interviewer_employee_id",
        "application_id",
        _resolved(F.col("_requisition").isNotNull(), F.col("req_id")).alias("requisition_sk"),
        _resolved(F.col("_candidate").isNotNull(), F.col("candidate_id")).alias("candidate_sk"),
        "interview_type",
        "loop_id",
        "session_index",
        "interview_format",
        "original_scheduled_start_utc",
        "scheduled_start_utc",
        keys.date_key(F.to_date("scheduled_start_utc")).alias("scheduled_date_key"),
        "reschedule_count",
        "final_status",
        "completed_at_utc",
        "feedback_submitted_at_utc",
        latency.alias("feedback_latency_hours"),
        _when_completed(completed, latency <= 24).alias("feedback_within_24h"),
        _when_completed(completed, latency <= 48).alias("feedback_within_48h"),
        F.when(
            completed,
            F.col("feedback_submitted_at_utc").isNull() & F.coalesce(overdue, F.lit(False)),
        ).alias("feedback_missing"),
        "recommendation",
        F.coalesce(F.col("recommendation_updated"), F.lit(False)).alias("recommendation_updated"),
        "start_tz_inferred",
    )
    return _point_in_time(_with_load(built, soft_cap), employees).select(*SCHEMA.fieldNames())


def _interviews(events: DataFrame) -> DataFrame:
    """Per interview: what its newest scheduled event says, its final start and its status."""
    scheduled = _newest(events.where(F.col("event_type") == "interview_scheduled")).select(
        "interview_id",
        "application_id",
        "req_id",
        "interview_type",
        "loop_id",
        "session_index",
        "interview_format",
        "interviewer_ids",
        F.col("scheduled_start_utc").alias("original_scheduled_start_utc"),
        F.col("start_tz_inferred").alias("_scheduled_tz_inferred"),
    )
    moves = events.where(F.col("event_type") == "interview_rescheduled")
    counted = moves.groupBy("interview_id").agg(F.count(F.lit(1)).alias("_reschedules"))
    last_move = _newest(moves).select(
        "interview_id",
        F.col("new_start_utc").alias("_new_start"),
        F.col("start_tz_inferred").alias("_moved_tz_inferred"),
    )
    lifecycle = (
        "interview_scheduled",
        "interview_rescheduled",
        "interview_completed",
        "interview_cancelled",
        "interview_no_show",
    )
    last = _newest(events.where(F.col("event_type").isin(*lifecycle))).select(
        "interview_id",
        _status(F.col("event_type"), F.col("no_show_party")).alias("final_status"),
        F.when(F.col("event_type") == "interview_completed", F.col("actual_end_utc")).alias(
            "completed_at_utc"
        ),
    )
    return (
        scheduled.join(counted, "interview_id", "left")
        .join(last_move, "interview_id", "left")
        .join(last, "interview_id", "left")
        .select(
            "interview_id",
            "application_id",
            "req_id",
            "interview_type",
            "loop_id",
            "session_index",
            "interview_format",
            "interviewer_ids",
            "original_scheduled_start_utc",
            F.coalesce("_new_start", "original_scheduled_start_utc").alias("scheduled_start_utc"),
            F.coalesce("_reschedules", F.lit(0)).cast(IntegerType()).alias("reschedule_count"),
            F.coalesce("final_status", F.lit("scheduled")).alias("final_status"),
            "completed_at_utc",
            F.when(F.col("_new_start").isNotNull(), F.col("_moved_tz_inferred"))
            .otherwise(F.col("_scheduled_tz_inferred"))
            .alias("start_tz_inferred"),
        )
    )


def _feedback(events: DataFrame) -> DataFrame:
    """Per (interview, interviewer): the submission's time, the newest recommendation, and
    whether an update replaced the first one."""
    submitted = _newest(
        events.where(F.col("event_type") == "feedback_submitted"),
        ("interview_id", "interviewer_id"),
    ).select(
        "interview_id",
        "interviewer_id",
        F.col("event_ts").alias("feedback_submitted_at_utc"),
        F.col("recommendation").alias("_submitted"),
    )
    updated = _newest(
        events.where(F.col("event_type") == "feedback_updated"), ("interview_id", "interviewer_id")
    ).select("interview_id", "interviewer_id", F.col("recommendation").alias("_updated"))
    return submitted.join(updated, ["interview_id", "interviewer_id"], "full").select(
        "interview_id",
        F.col("interviewer_id").alias("interviewer_employee_id"),
        "feedback_submitted_at_utc",
        F.coalesce("_updated", "_submitted").alias("recommendation"),
        F.col("_updated").isNotNull().alias("recommendation_updated"),
    )


def _with_load(rows: DataFrame, soft_cap: int) -> DataFrame:
    """Each row's interviewer load that UTC ISO week, cancelled interviews left out."""
    week = Window.partitionBy("interviewer_employee_id", "_week")
    counted = (F.col("final_status") != "cancelled").cast(IntegerType())
    loaded = rows.withColumn(
        "_week", F.date_trunc("week", F.col("scheduled_start_utc"))
    ).withColumn(
        "interviewer_weekly_load",
        F.coalesce(F.sum(counted).over(week), F.lit(0)).cast(IntegerType()),
    )
    return loaded.withColumn("is_overloaded", F.col("interviewer_weekly_load") > soft_cap).drop(
        "_week"
    )


def _point_in_time(rows: DataFrame, employees: DataFrame) -> DataFrame:
    """The interviewer's dim_employee version in effect on the final start's date, else -1."""
    versions = employees.where(F.col("employee_id").isNotNull()).select(
        F.col("employee_id").alias("_emp"),
        F.col("employee_sk").alias("_sk"),
        F.col("effective_from").alias("_from"),
        F.col("effective_to").alias("_to"),
    )
    day = F.to_date("scheduled_start_utc")
    on = (
        (F.col("interviewer_employee_id") == F.col("_emp"))
        & (F.col("_from") <= day)
        & (day < F.col("_to"))
    )
    return rows.join(versions, on, "left").withColumn(
        "interviewer_employee_sk", F.coalesce(F.col("_sk"), F.lit(keys.UNKNOWN).cast(LongType()))
    )


def _newest(events: DataFrame, by: tuple[str, ...] = ("interview_id",)) -> DataFrame:
    """The newest event per `by`, by event time and then event id."""
    order = Window.partitionBy(*by).orderBy(F.col("event_ts").desc(), F.col("event_id").desc())
    return events.withColumn("_n", F.row_number().over(order)).where(F.col("_n") == 1)


def _status(event_type: Column, party: Column) -> Column:
    return (
        F.when(event_type == "interview_completed", "completed")
        .when(event_type == "interview_cancelled", "cancelled")
        .when(event_type == "interview_no_show", F.concat(F.lit("no_show_"), party))
        .otherwise("scheduled")
    )


def _when_completed(completed: Column, within: Column) -> Column:
    return F.when(completed, F.coalesce(within, F.lit(False)))


def _resolved(known: Column, natural: Column) -> Column:
    return F.when(known & natural.isNotNull(), keys.surrogate(natural)).otherwise(
        F.lit(keys.UNKNOWN).cast(LongType())
    )
