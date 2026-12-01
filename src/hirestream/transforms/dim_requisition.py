"""gold.dim_requisition: one row per requisition, its current state (SCD1; SPEC §10.2, ADR-0025).

Built from `silver.ats_requisitions`, which already holds each requisition's latest version
(ADR-0022). `days_open` is a duration (SPEC §10.1: days, 2 decimals) from `opened_at` to
`closed_at`. For a requisition still open, it counts to the as-of time of the latest committed
extract the silver tables hold: days open as of the extract, not as of today, so rebuilding from
the same silver always gives the same value.
"""

from __future__ import annotations

from datetime import datetime
from typing import Final

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from hirestream.transforms.common import keys

TABLE: Final = "dim_requisition"
KEY: Final = "requisition_sk"
NATURAL: Final = "req_id"
# Descriptive text: "unknown" in the unknown member. Ids stay null there (ADR-0025).
TEXT: Final = ("title", "role_family", "job_level", "org", "team", "location_city", "status")
SECONDS_A_DAY: Final = 86_400

SCHEMA: Final = StructType(
    [
        StructField(KEY, LongType(), False),
        StructField(NATURAL, StringType()),
        StructField("title", StringType()),
        StructField("role_family", StringType()),
        StructField("job_level", StringType()),
        StructField("org", StringType()),
        StructField("team", StringType()),
        StructField("location_city", StringType()),
        StructField("headcount", IntegerType()),
        StructField("is_evergreen", BooleanType()),
        StructField("is_internal_only", BooleanType()),
        StructField("status", StringType()),  # open, on_hold, filled, cancelled
        StructField("opened_date", DateType()),
        StructField("closed_date", DateType()),
        StructField("hiring_manager_employee_id", StringType()),
        StructField("recruiter_employee_id", StringType()),
        StructField("days_open", DoubleType()),
    ]
)


def build(requisitions: DataFrame, extracted_at: datetime) -> DataFrame:
    """The unknown member and one row per row of `silver.ats_requisitions`. `extracted_at` is
    the as-of time of the latest extract those rows come from."""
    end = F.coalesce(F.col("closed_at"), F.lit(extracted_at))
    seconds = F.unix_seconds(end) - F.unix_seconds(F.col("opened_at"))
    known = requisitions.select(
        keys.surrogate(F.col(NATURAL)).alias(KEY),
        NATURAL,
        "title",
        "role_family",
        "job_level",
        "org",
        "team",
        "location_city",
        "headcount",
        "is_evergreen",
        "is_internal_only",
        "status",
        F.to_date("opened_at").alias("opened_date"),
        F.to_date("closed_at").alias("closed_date"),
        F.col("hiring_manager_id").alias("hiring_manager_employee_id"),
        F.col("recruiter_id").alias("recruiter_employee_id"),
        F.round(seconds / SECONDS_A_DAY, 2).cast(DoubleType()).alias("days_open"),
    )
    spark = requisitions.sparkSession
    unknown = spark.createDataFrame([keys.unknown_row(SCHEMA, KEY, TEXT)], SCHEMA)
    return unknown.unionByName(known)
