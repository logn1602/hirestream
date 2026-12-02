"""gold.fct_jobboard_event: one row per job board event, partitioned by `event_date_key`
(SPEC §10.4, ADR-0029).

Built from job board silver, one row per deduped event:
- **Bot rules,** per visitor-day (the visitor's events on one UTC date), in SPEC's order; the first
  that matches names the rule, and flags every event of that visitor-day:
  1. `rapid_views`: more than 60 job views in any 10 minutes;
  2. `bot_user_agent`: a known bot user agent: a crawler that names itself (bot, crawler,
     spider, slurp), a scraping framework, or an HTTP library rather than a browser;
  3. `view_only_session`: a session with more than 100 job views and nothing else. A job view
     comes with the job's detail page (ADR-0007), so those page views don't count as something
     else; a search, a save, an application or any other page does.
  Spoofed bots with fewer than 61 views in any 10 minutes pass, as ADR-0007 designed.
- **Keys:** `employee_sk` is null for an external visitor and, for an internal one, the
  dim_employee version in effect on the event's date, or -1; `requisition_sk` is null for an
  event without a requisition, and -1 when silver doesn't have it.

Every rule looks only at the events of one date, so a date's partition is a function of that
date's events and the dimensions: an incremental run rebuilds just the dates silver touched.
"""

from __future__ import annotations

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
    TimestampType,
)

from hirestream.transforms.common import keys

TABLE: Final = "fct_jobboard_event"
PARTITION: Final = "event_date_key"
RULES: Final = ("rapid_views", "bot_user_agent", "view_only_session")
RAPID_WINDOW_MS: Final = 10 * 60 * 1000
RAPID_VIEWS: Final = 60  # more than this many job views in any 10 minutes
SESSION_VIEWS: Final = 100  # a view-only session with more than this many job views
# Known bot user agents: crawlers that name themselves, scraping frameworks, HTTP libraries.
BOT_AGENT: Final = (
    r"(?i)(bot|crawl|spider|slurp|scrapy|python-requests|python-urllib|curl/|wget/"
    r"|go-http-client|headless)"
)

SCHEMA: Final = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("event_ts_utc", TimestampType()),
        StructField("event_type", StringType()),
        StructField("session_id", StringType()),
        StructField("visitor_id", StringType()),
        StructField("employee_sk", LongType()),  # null for an external visitor
        StructField("is_internal", BooleanType(), False),
        StructField("requisition_sk", LongType()),  # null for an event without a requisition
        StructField("application_id", StringType()),
        StructField("page_type", StringType()),
        StructField("referrer_type", StringType()),
        StructField("device_type", StringType()),
        StructField("results_count", LongType()),
        StructField("position_in_results", LongType()),
        StructField("is_suspected_bot", BooleanType(), False),
        StructField("bot_rule", StringType()),
        StructField(PARTITION, IntegerType(), False),  # last: the table's partition column
    ]
)


def build(
    events: DataFrame, employees: DataFrame, requisitions: DataFrame, tasks: int | None = None
) -> DataFrame:
    """Every event of `events` (job board silver, already narrowed to the dates to rebuild)
    with its keys and bot flags. `employees` is the live dim_employee. `tasks` spreads the
    visitor-day windows over that many tasks, about one per date: the session's few shuffle
    partitions would each sort dozens of dates at once (ADR-0029)."""
    if tasks is not None:
        events = events.repartition(tasks, "visitor_id", "event_date")
    day = Window.partitionBy("visitor_id", "event_date")
    viewing = F.col("event_type") == "job_view"
    job_page = (F.col("event_type") == "page_view") & (F.col("page_type") == "job_detail")
    recent = (
        Window.partitionBy("visitor_id", "event_date")
        .orderBy(F.unix_millis(F.col("event_ts_utc")))
        .rangeBetween(-(RAPID_WINDOW_MS - 1), 0)
    )
    session = Window.partitionBy("visitor_id", "event_date", "session_id")
    flagged = (
        events.withColumn("_views", F.sum(viewing.cast(IntegerType())).over(recent))
        .withColumn("_rapid", F.max(viewing & (F.col("_views") > RAPID_VIEWS)).over(day))
        .withColumn(
            "_agent",
            F.max(F.coalesce(F.col("user_agent").rlike(BOT_AGENT), F.lit(False))).over(day),
        )
        .withColumn("_session_views", F.sum(viewing.cast(IntegerType())).over(session))
        .withColumn("_other", F.max(~viewing & ~job_page).over(session))
        .withColumn(
            "_crawl",
            F.max((F.col("_session_views") > SESSION_VIEWS) & ~F.col("_other")).over(day),
        )
    )
    rule = (
        F.when(F.col("visitor_id").isNull(), F.lit(None).cast(StringType()))
        .when(F.col("_rapid"), F.lit(RULES[0]))
        .when(F.col("_agent"), F.lit(RULES[1]))
        .when(F.col("_crawl"), F.lit(RULES[2]))
    )
    known = requisitions.select(F.col("req_id").alias("_req"), F.lit(True).alias("_requisition"))
    rows = flagged.withColumn("bot_rule", rule).join(
        known, F.col("req_id") == F.col("_req"), "left"
    )
    resolved = _point_in_time(rows, employees)
    return resolved.select(
        "event_id",
        "event_ts_utc",
        "event_type",
        "session_id",
        "visitor_id",
        F.when(F.col("employee_id").isNotNull(), F.coalesce(F.col("_sk"), _unknown())).alias(
            "employee_sk"
        ),
        F.col("employee_id").isNotNull().alias("is_internal"),
        F.when(
            F.col("req_id").isNotNull(),
            F.when(F.col("_requisition").isNotNull(), keys.surrogate(F.col("req_id"))).otherwise(
                _unknown()
            ),
        ).alias("requisition_sk"),
        "application_id",
        "page_type",
        "referrer_type",
        "device_type",
        "results_count",
        "position_in_results",
        F.col("bot_rule").isNotNull().alias("is_suspected_bot"),
        "bot_rule",
        keys.date_key(F.col("event_date")).alias(PARTITION),
    )


def _point_in_time(rows: DataFrame, employees: DataFrame) -> DataFrame:
    """The internal visitor's dim_employee version on the event's date, as `_sk`."""
    versions = employees.where(F.col("employee_id").isNotNull()).select(
        F.col("employee_id").alias("_emp"),
        F.col("employee_sk").alias("_sk"),
        F.col("effective_from").alias("_from"),
        F.col("effective_to").alias("_to"),
    )
    on = (
        (F.col("employee_id") == F.col("_emp"))
        & (F.col("_from") <= F.col("event_date"))
        & (F.col("event_date") < F.col("_to"))
    )
    return rows.join(versions, on, "left")


def _unknown() -> Column:
    return F.lit(keys.UNKNOWN).cast(LongType())
