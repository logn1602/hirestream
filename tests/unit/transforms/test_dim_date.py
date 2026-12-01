"""gold.dim_date against Python's own calendar (SPEC §10.2, ADR-0025)."""

from datetime import date, timedelta

import pytest
from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F

from hirestream.transforms import dim_date
from hirestream.transforms.common import keys

START, END = date(2025, 1, 1), date(2025, 12, 31)  # dev's window


@pytest.fixture(scope="module")
def table(spark: SparkSession) -> list[Row]:
    return dim_date.build(spark, START, END).collect()


def known(table: list[Row]) -> dict[date, Row]:
    return {r.date: r for r in table if r.date_key != keys.UNKNOWN}


def test_the_range_runs_from_30_days_before_to_365_after(table: list[Row]) -> None:
    days = sorted(known(table))
    assert days[0] == START - timedelta(days=30) and days[-1] == END + timedelta(days=365)
    assert len(days) == 30 + 365 + 365 and len(table) == len(days) + 1  # + the unknown member


def test_every_day_agrees_with_pythons_iso_calendar(table: list[Row]) -> None:
    for day, r in known(table).items():
        iso = day.isocalendar()
        assert (r.iso_year, r.iso_week, r.day_of_week) == (iso.year, iso.week, iso.weekday)
        assert r.week_start_date == day - timedelta(days=iso.weekday - 1)
        assert r.week_start_date.isoweekday() == 1  # a Monday
        assert (r.year, r.month, r.quarter) == (day.year, day.month, (day.month + 2) // 3)
        assert r.month_start_date == day.replace(day=1)
        assert r.is_weekend == (iso.weekday >= 6)


def test_iso_weeks_cross_year_boundaries(table: list[Row]) -> None:
    rows = known(table)
    for day, iso_year, iso_week in [
        (date(2024, 12, 30), 2025, 1),  # a Monday still in 2024 opens ISO 2025
        (date(2025, 12, 28), 2025, 52),
        (date(2025, 12, 29), 2026, 1),
        (date(2026, 12, 31), 2026, 53),  # 2026 starts on a Thursday: 53 ISO weeks
    ]:
        assert (rows[day].iso_year, rows[day].iso_week) == (iso_year, iso_week), day


def test_date_keys_are_yyyymmdd_as_facts_will_compute_them(
    spark: SparkSession, table: list[Row]
) -> None:
    assert all(r.date_key == int(d.strftime("%Y%m%d")) for d, r in known(table).items())
    built = dim_date.build(spark, START, END).where(F.col("date_key") != keys.UNKNOWN)
    assert built.where(keys.date_key(F.col("date")) != F.col("date_key")).count() == 0
    assert len({r.date_key for r in table}) == len(table)


def test_the_unknown_member_has_key_minus_one_and_nothing_else(table: list[Row]) -> None:
    [unknown] = [r for r in table if r.date_key == keys.UNKNOWN]
    assert all(value is None for name, value in unknown.asDict().items() if name != "date_key")


def test_an_inverted_window_is_refused() -> None:
    with pytest.raises(ValueError, match="is before sim_start"):
        dim_date.days(END, START)
