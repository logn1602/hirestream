"""gold.fct_application_pipeline: one row per application, its funnel so far (an accumulating
snapshot; SPEC §10.4, ADR-0027).

Built from ATS silver (applications, stage changes, offers, candidates, requisitions) and
scheduling silver:
- **Milestones** are date keys of the first entry into each stage, from the stage changes, with
  `applied` from `applied_at`. `offer_decision` is the offer's `decided_at` once it was accepted
  or declined. `start` is the accepted offer's `start_date` while the outcome is hired: a
  no-start, which flips the status after the start date, removes it again (SPEC §6.6's late
  correction).
- **Outcome** is the application's status (active reads in_progress); `outcome_stage` and
  `outcome_reason` are set once it has ended.
- **Lags** are days between the milestones' timestamps, to 2 decimals (SPEC §10.1).
- **Interviews:** `interview_count` counts completed interviews, and `feedback_pending_count`
  counts their interviewers with no feedback submitted. An interview reaches its application
  through its `interview_scheduled` event, the only one that names it, so an interview whose
  scheduled event silver never received isn't counted.
- **Keys** are the dimensions' hashes when the natural key exists in silver, else -1, the unknown
  member (SPEC §10.1). A key resolves again whenever its application is recomputed.
- **`row_hash`** covers every column except itself and `_updated_run_id`.

An incremental run recomputes only the applications touched since the last build, each from its
full history, and merges them into the previous version: untouched rows are kept as they were, and
a recomputed row keeps its `_updated_run_id` unless its `row_hash` changed. A full build merges the
same way, so both give the same rows.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from datetime import date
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

TABLE: Final = "fct_application_pipeline"
KEY: Final = "application_id"
STAGES: Final = ("applied", "recruiter_screen", "phone_screen", "onsite", "offer")
MILESTONES: Final = (*STAGES, "offer_decision", "start")
OUTCOMES: Final[Mapping[str, str]] = {
    "active": "in_progress",
    "rejected": "rejected",
    "withdrawn": "withdrawn",
    "hired": "hired",
    "offer_declined": "offer_declined",
    "no_start": "no_start",
}
# (column, from milestone, to milestone): days between their timestamps.
LAGS: Final = (
    ("days_applied_to_screen", "applied", "recruiter_screen"),
    ("days_screen_to_phone", "recruiter_screen", "phone_screen"),
    ("days_phone_to_onsite", "phone_screen", "onsite"),
    ("days_onsite_to_offer", "onsite", "offer"),
    ("days_applied_to_offer", "applied", "offer"),
    ("days_offer_to_decision", "offer", "offer_decision"),
    ("days_applied_to_accept", "applied", "accepted"),  # time to hire
)
SECONDS_A_DAY: Final = 86_400
UPDATED_RUN: Final = "_updated_run_id"

SCHEMA: Final = StructType(
    [
        StructField(KEY, StringType(), False),
        StructField("candidate_sk", LongType(), False),
        StructField("requisition_sk", LongType(), False),
        StructField("channel_key", LongType(), False),
        StructField("is_internal", BooleanType()),
        *(StructField(f"{m}_date_key", IntegerType()) for m in MILESTONES),
        StructField("current_stage", StringType()),
        StructField("outcome", StringType()),
        StructField("outcome_stage", StringType()),
        StructField("outcome_reason", StringType()),
        *(StructField(name, DoubleType()) for name, _, _ in LAGS),
        StructField("interview_count", IntegerType(), False),
        StructField("feedback_pending_count", IntegerType(), False),
        StructField("last_event_ts", TimestampType()),
        StructField("row_hash", LongType(), False),
        StructField(UPDATED_RUN, StringType(), False),
    ]
)
HASHED: Final = tuple(n for n in SCHEMA.fieldNames() if n not in ("row_hash", UPDATED_RUN))


def build(
    applications: DataFrame,
    changes: DataFrame,
    offers: DataFrame,
    candidates: DataFrame,
    requisitions: DataFrame,
    events: DataFrame,
    channels: Iterable[str],
) -> DataFrame:
    """Every application's row, without `_updated_run_id` (`merge` sets it). Pass only the
    applications to recompute, with all their history: rows are built per application."""
    entries = changes.where(
        F.col("to_stage").isin(*STAGES[1:]) & ~F.col("from_stage").eqNullSafe(F.col("to_stage"))
    )
    stages = entries.groupBy(KEY).agg(
        *(F.min(F.when(F.col("to_stage") == s, F.col("changed_at"))).alias(s) for s in STAGES[1:])
    )
    last_change = changes.groupBy(KEY).agg(F.max("changed_at").alias("_changed"))
    decided = F.col("_offer_status").isin("accepted", "declined")
    offer = offers.select(
        KEY,
        F.col("status").alias("_offer_status"),
        F.col("decided_at").alias("_decided_at"),
        F.col("start_date").alias("_start_date"),
        F.col("updated_at").alias("_offer_updated"),
    )
    known_candidates = candidates.select(
        "candidate_id", F.col("is_internal").alias("_internal"), F.lit(True).alias("_candidate")
    )
    known_requisitions = requisitions.select("req_id", F.lit(True).alias("_requisition"))
    rows = (
        applications.join(stages, KEY, "left")
        .join(last_change, KEY, "left")
        .join(offer, KEY, "left")
        .join(known_candidates, "candidate_id", "left")
        .join(known_requisitions, "req_id", "left")
        .join(_interviews(events), KEY, "left")
    )
    at = {
        "applied": F.col("applied_at"),
        **{s: F.col(s) for s in STAGES[1:]},
        "offer_decision": F.when(decided, F.col("_decided_at")),
        "accepted": F.when(F.col("_offer_status") == "accepted", F.col("_decided_at")),
    }
    hired = F.col("status") == "hired"
    ended = F.col("status") != "active"
    columns = [
        F.col(KEY),
        _resolved(F.col("_candidate").isNotNull(), F.col("candidate_id")).alias("candidate_sk"),
        _resolved(F.col("_requisition").isNotNull(), F.col("req_id")).alias("requisition_sk"),
        _resolved(F.col("source_channel").isin(*channels), F.col("source_channel")).alias(
            "channel_key"
        ),
        F.col("_internal").alias("is_internal"),
        *(keys.date_key(F.to_date(at[m])).alias(f"{m}_date_key") for m in MILESTONES[:-1]),
        keys.date_key(F.when(hired, F.col("_start_date"))).alias("start_date_key"),
        F.col("current_stage"),
        _outcome(F.col("status")).alias("outcome"),
        F.when(ended, F.col("current_stage")).alias("outcome_stage"),
        F.when(ended, F.col("status_reason")).alias("outcome_reason"),
        *(_days(at[a], at[b]).alias(name) for name, a, b in LAGS),
        F.coalesce(F.col("_interviews"), F.lit(0)).cast(IntegerType()).alias("interview_count"),
        F.coalesce(F.col("_pending"), F.lit(0)).cast(IntegerType()).alias("feedback_pending_count"),
        F.greatest(
            F.col("updated_at"), F.col("_changed"), F.col("_offer_updated"), F.col("_events_ts")
        ).alias("last_event_ts"),
    ]
    built = rows.select(*columns)
    return built.withColumn("row_hash", row_hash())


def row_hash() -> Column:
    """xxhash64 of the row as JSON, names included, so a null can't shift between columns."""
    return F.xxhash64(F.to_json(F.struct(*HASHED)))


def merge(
    recomputed: DataFrame, previous: DataFrame | None, touched: DataFrame | None, run_id: str
) -> DataFrame:
    """The new version: `previous` rows of applications not in `touched` (None: nothing kept),
    and the `recomputed` rows. A recomputed row whose `row_hash` the previous version already had
    keeps that row's `_updated_run_id`; a new or changed one gets `run_id`."""
    if previous is None:
        return recomputed.withColumn(UPDATED_RUN, F.lit(run_id)).select(*SCHEMA.fieldNames())
    before = previous.select(
        KEY, F.col("row_hash").alias("_old_hash"), F.col(UPDATED_RUN).alias("_old_run")
    )
    fresh = (
        recomputed.join(before, KEY, "left")
        .withColumn(
            UPDATED_RUN,
            F.when(F.col("_old_hash") == F.col("row_hash"), F.col("_old_run")).otherwise(
                F.lit(run_id)
            ),
        )
        .select(*SCHEMA.fieldNames())
    )
    if touched is None:
        return fresh
    kept = previous.join(touched, KEY, "left_anti").select(*SCHEMA.fieldNames())
    return kept.unionByName(fresh)


def touched_applications(
    applications: DataFrame,
    changes: DataFrame,
    offers: DataFrame,
    candidates: DataFrame,
    requisitions: DataFrame,
    events: DataFrame,
    ats_dates: Mapping[str, Sequence[date]],
    event_dates: Sequence[date],
) -> DataFrame:
    """The applications whose rows may have changed: any of their ATS rows, their candidate or
    their requisition updated on an ATS-touched date of that table (`ats_dates`, by source table),
    or any of their interviews with an event on a touched event date. One column, distinct."""

    def on(df: DataFrame, column: str, table: str) -> DataFrame:
        return df.where(F.to_date(F.col(column)).isin(list(ats_dates.get(table, ()))))

    owners = applications.select(KEY, "candidate_id", "req_id")
    interviews = _scheduled(events).select("interview_id", KEY)
    found = [
        on(applications, "updated_at", "applications").select(KEY),
        on(changes, "changed_at", "application_stage_changes").select(KEY),
        on(offers, "updated_at", "offers").select(KEY),
        owners.join(
            on(candidates, "updated_at", "candidates").select("candidate_id"), "candidate_id"
        ).select(KEY),
        owners.join(
            on(requisitions, "updated_at", "requisitions").select("req_id"), "req_id"
        ).select(KEY),
        events.where(F.to_date(F.col("event_ts")).isin(list(event_dates)))
        .select("interview_id")
        .join(interviews, "interview_id")
        .select(KEY),
    ]
    out = found[0]
    for df in found[1:]:
        out = out.unionByName(df)
    return out.where(F.col(KEY).isNotNull()).distinct()


def _scheduled(events: DataFrame) -> DataFrame:
    """Each interview's application and interviewers, from its newest `interview_scheduled`."""
    newest = Window.partitionBy("interview_id").orderBy(F.col("event_ts").desc(), F.col("event_id"))
    scheduled = events.where(F.col("event_type") == "interview_scheduled")
    return (
        scheduled.withColumn("_n", F.row_number().over(newest))
        .where(F.col("_n") == 1)
        .select("interview_id", KEY, "interviewer_ids")
    )


def _interviews(events: DataFrame) -> DataFrame:
    """Per application: completed interviews, their interviewers still owing feedback, and the
    newest event of any of its interviews."""
    scheduled = _scheduled(events)
    completed = (
        events.where(F.col("event_type") == "interview_completed").select("interview_id").distinct()
    )
    submitted = (
        events.where(F.col("event_type") == "feedback_submitted")
        .select("interview_id", "interviewer_id")
        .distinct()
    )
    done = scheduled.join(completed, "interview_id")
    owing = (
        done.select("interview_id", KEY, F.explode("interviewer_ids").alias("interviewer_id"))
        .join(submitted, ["interview_id", "interviewer_id"], "left_anti")
        .groupBy(KEY)
        .agg(F.count(F.lit(1)).alias("_pending"))
    )
    counted = done.groupBy(KEY).agg(F.count(F.lit(1)).alias("_interviews"))
    newest = (
        events.select("interview_id", "event_ts")
        .join(scheduled.select("interview_id", KEY), "interview_id")
        .groupBy(KEY)
        .agg(F.max("event_ts").alias("_events_ts"))
    )
    return newest.join(counted, KEY, "full").join(owing, KEY, "full")


def _resolved(known: Column, natural: Column) -> Column:
    """The dimension's key for `natural`, or the unknown member's when it isn't there."""
    return F.when(known & natural.isNotNull(), keys.surrogate(natural)).otherwise(
        F.lit(keys.UNKNOWN).cast(LongType())
    )


def _outcome(status: Column) -> Column:
    out = F.lit(None).cast(StringType())
    for source, outcome in OUTCOMES.items():
        out = F.when(status == source, F.lit(outcome)).otherwise(out)
    return out


def _days(start: Column, end: Column) -> Column:
    seconds = F.unix_seconds(end) - F.unix_seconds(start)
    return F.round(seconds / SECONDS_A_DAY, 2).cast(DoubleType())
