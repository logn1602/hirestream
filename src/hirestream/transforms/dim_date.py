"""gold.dim_date: one row per calendar day of the simulation and around it (SPEC §10.2, ADR-0025).

ISO year and week come from Python's `date.isocalendar`, which is exact where they differ from
the calendar year (2024-12-30 is in ISO 2025-W01). Weeks start on Monday, as the metrics' ISO
weeks do (SPEC §13), and `day_of_week` is ISO's 1 (Monday) to 7 (Sunday). A few hundred rows,
built in Python and handed to Spark.
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any, Final

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    BooleanType,
    DateType,
    IntegerType,
    StructField,
    StructType,
)

from hirestream.transforms.common import keys

TABLE: Final = "dim_date"
KEY: Final = "date_key"
NATURAL: Final = "date"
LEAD_DAYS: Final = 30  # the range starts this many days before sim_start (SPEC §10.2)
TAIL_DAYS: Final = 365  # and ends this many days after sim_end

SCHEMA: Final = StructType(
    [
        StructField(KEY, IntegerType(), False),  # yyyymmdd
        StructField(NATURAL, DateType()),
        StructField("iso_year", IntegerType()),
        StructField("iso_week", IntegerType()),
        StructField("week_start_date", DateType()),  # the Monday of the ISO week
        StructField("month", IntegerType()),
        StructField("quarter", IntegerType()),
        StructField("year", IntegerType()),
        StructField("month_start_date", DateType()),
        StructField("day_of_week", IntegerType()),  # ISO: 1 Monday .. 7 Sunday
        StructField("is_weekend", BooleanType()),
    ]
)


def days(sim_start: date, sim_end: date) -> list[date]:
    """Every day from LEAD_DAYS before sim_start to TAIL_DAYS after sim_end, inclusive."""
    if sim_end < sim_start:
        raise ValueError(f"sim_end {sim_end} is before sim_start {sim_start}")
    first = sim_start - timedelta(days=LEAD_DAYS)
    count = (sim_end - sim_start).days + LEAD_DAYS + TAIL_DAYS + 1
    return [first + timedelta(days=n) for n in range(count)]


def row(day: date) -> tuple[Any, ...]:
    """One day's row, in SCHEMA's order."""
    iso = day.isocalendar()
    return (
        day.year * 10_000 + day.month * 100 + day.day,
        day,
        iso.year,
        iso.week,
        day - timedelta(days=iso.weekday - 1),
        day.month,
        (day.month - 1) // 3 + 1,
        day.year,
        day.replace(day=1),
        iso.weekday,
        iso.weekday >= 6,
    )


def build(spark: SparkSession, sim_start: date, sim_end: date) -> DataFrame:
    """The unknown member (date_key -1, every attribute null) and every day of the range."""
    rows = [keys.unknown_row(SCHEMA, KEY, ()), *(row(day) for day in days(sim_start, sim_end))]
    return spark.createDataFrame(rows, SCHEMA)
