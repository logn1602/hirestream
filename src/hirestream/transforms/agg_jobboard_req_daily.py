"""gold.agg_jobboard_req_daily: one row per requisition and day of job board activity (SPEC §10.4,
ADR-0029).

Built from fct_jobboard_event's rows that name a requisition. Suspected bots are left out of every
measure but `bot_views_excluded`, their job views. `unique_visitors` counts the visitors who viewed
the requisition that day; `internal_views` the job views of internal visitors.
"""

from __future__ import annotations

from typing import Final

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StructField, StructType

TABLE: Final = "agg_jobboard_req_daily"

SCHEMA: Final = StructType(
    [
        StructField("requisition_sk", LongType(), False),
        StructField("event_date_key", IntegerType(), False),
        StructField("views", LongType(), False),
        StructField("unique_visitors", LongType(), False),
        StructField("internal_views", LongType(), False),
        StructField("saves", LongType(), False),
        StructField("apply_starts", LongType(), False),
        StructField("apply_submits", LongType(), False),
        StructField("bot_views_excluded", LongType(), False),
    ]
)


def build(events: DataFrame) -> DataFrame:
    """One row per (requisition, day) with any event in `events` (fct_jobboard_event)."""
    human = ~F.col("is_suspected_bot")
    view = F.col("event_type") == "job_view"

    def count(condition: Column) -> Column:
        return F.count_if(condition).cast(LongType())

    return (
        events.where(F.col("requisition_sk").isNotNull())
        .groupBy("requisition_sk", "event_date_key")
        .agg(
            count(human & view).alias("views"),
            F.count_distinct(F.when(human & view, F.col("visitor_id")))
            .cast(LongType())
            .alias("unique_visitors"),
            count(human & view & F.col("is_internal")).alias("internal_views"),
            count(human & (F.col("event_type") == "job_save")).alias("saves"),
            count(human & (F.col("event_type") == "apply_start")).alias("apply_starts"),
            count(human & (F.col("event_type") == "apply_submit")).alias("apply_submits"),
            count(~human & view).alias("bot_views_excluded"),
        )
        .select(*SCHEMA.fieldNames())
    )
