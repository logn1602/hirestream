"""gold.dim_candidate: one row per candidate, its current state (SCD1; SPEC §10.2, ADR-0025).

Built from `silver.ats_candidates`, which has already dropped names and phone and hashed the
email (ADR-0022): gold has no names or emails, only `email_hash`. `first_applied_date` is the UTC
date of the candidate's earliest `applied_at` in `silver.ats_applications`, null for a candidate
with no application.
"""

from __future__ import annotations

from typing import Final

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from hirestream.transforms.common import keys

TABLE: Final = "dim_candidate"
KEY: Final = "candidate_sk"
NATURAL: Final = "candidate_id"
# Descriptive text: "unknown" in the unknown member. Ids and the hash stay null there (ADR-0025).
TEXT: Final = ("location_city", "location_country")

SCHEMA: Final = StructType(
    [
        StructField(KEY, LongType(), False),
        StructField(NATURAL, StringType()),
        StructField("is_internal", BooleanType()),
        StructField("employee_id", StringType()),  # an internal candidate's employee id
        StructField("location_city", StringType()),
        StructField("location_country", StringType()),
        StructField("email_hash", StringType()),
        StructField("first_applied_date", DateType()),
    ]
)


def build(candidates: DataFrame, applications: DataFrame) -> DataFrame:
    """The unknown member and one row per row of `silver.ats_candidates`."""
    first = applications.groupBy(NATURAL).agg(
        F.to_date(F.min("applied_at")).alias("first_applied_date")
    )
    known = candidates.join(first, NATURAL, "left").select(
        keys.surrogate(F.col(NATURAL)).alias(KEY),
        NATURAL,
        "is_internal",
        "employee_id",
        *TEXT,
        "email_hash",
        "first_applied_date",
    )
    spark = candidates.sparkSession
    unknown = spark.createDataFrame([keys.unknown_row(SCHEMA, KEY, TEXT)], SCHEMA)
    return unknown.unionByName(known)
