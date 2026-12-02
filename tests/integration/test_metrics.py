"""The metrics views on Postgres fixtures (SPEC §13, §19): hand-made gold loaded into a fresh
warehouse, the views refreshed, each view's rows against values worked out by hand."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest

from hirestream.transforms import gold
from hirestream.transforms.common.lake import LakePaths
from hirestream.warehouse import load, metrics
from hirestream.warehouse.gold_files import LocalLake
from tests.pg import integration
from tests.unit.warehouse.gold_lake import write_gold

pytestmark = [pytest.mark.integration, integration]

LAST_EVENT = datetime(2025, 3, 31, 12, tzinfo=UTC)  # the data's newest event: its as-of date


def key(day: date) -> int:
    return int(day.strftime("%Y%m%d"))


def dates() -> list[dict[str, Any]]:
    first = date(2025, 1, 1)
    return [
        {
            "date_key": key(d),
            "date": d,
            "week_start_date": d - timedelta(days=d.weekday()),
            "month_start_date": d.replace(day=1),
        }
        for d in (first + timedelta(days=n) for n in range(150))
    ]


def application(app: str, outcome: str, applied: date, **more: Any) -> dict[str, Any]:
    return {
        "application_id": app,
        "candidate_sk": 1,
        "requisition_sk": 7,
        "channel_key": 10,
        "is_internal": False,
        "applied_date_key": key(applied),
        "outcome": outcome,
        "current_stage": "offer",
        "last_event_ts": LAST_EVENT,
        **more,
    }


@pytest.fixture
def wh(tmp_path: Path, fresh_db: str) -> Iterator[psycopg.Connection[Any]]:
    write_gold(tmp_path, "dim_date", "v1", dates())
    write_gold(tmp_path, "dim_source_channel", "v1", [{"channel_key": 10, "channel": "referral"}])
    write_gold(
        tmp_path,
        "dim_requisition",
        "v1",
        [
            {
                "requisition_sk": 7,
                "req_id": "R7",
                "org": "eng",
                "role_family": "swe",
                "job_level": "L3",
                "status": "filled",
                "is_evergreen": False,
                "opened_date": date(2025, 1, 6),
                "closed_date": date(2025, 2, 5),
            },
            {
                "requisition_sk": 8,
                "req_id": "R8",
                "status": "filled",
                "is_evergreen": True,
                "opened_date": date(2025, 1, 6),
                "closed_date": date(2025, 2, 7),
            },
            {
                "requisition_sk": 9,
                "req_id": "R9",
                "status": "open",
                "is_evergreen": False,
                "opened_date": date(2025, 1, 6),
            },
        ],
    )
    write_gold(
        tmp_path,
        "dim_employee",
        "v1",
        [
            {"employee_sk": 100, "employee_id": "E1", "org": "eng"},
            {"employee_sk": 101, "employee_id": "E2", "org": "ops"},
        ],
    )
    jan6 = date(2025, 1, 6)
    write_gold(
        tmp_path,
        "fct_application_pipeline",
        "v1",
        [
            application(
                "a1",
                "hired",
                jan6,
                recruiter_screen_date_key=20250110,
                offer_date_key=20250201,
                offer_decision_date_key=20250203,
                start_date_key=20250217,
                days_applied_to_accept=28.5,
            ),
            application(
                "a2",
                "offer_declined",
                jan6,
                is_internal=True,
                offer_date_key=20250220,
                offer_decision_date_key=20250222,
            ),
            application(
                "a3",
                "no_start",
                date(2025, 1, 10),
                offer_date_key=20250316,
                offer_decision_date_key=20250317,
            ),
            application("a4", "rejected", jan6, current_stage="applied"),
            application(
                "a5",
                "hired",
                date(2025, 3, 3),
                is_internal=True,
                offer_date_key=20250310,
                offer_decision_date_key=20250312,
                start_date_key=20250410,
                days_applied_to_accept=9.0,
            ),
        ],
    )
    write_gold(
        tmp_path,
        "fct_interview",
        "v1",
        [
            {
                "interview_id": "I1",
                "interviewer_employee_id": "E1",
                "interviewer_employee_sk": 100,
                "interview_type": "onsite",
                "scheduled_date_key": 20250106,
                "final_status": "completed",
                "feedback_latency_hours": 10.0,
                "feedback_within_24h": True,
                "feedback_within_48h": True,
                "interviewer_weekly_load": 5,
                "is_overloaded": True,
            },
            {
                "interview_id": "I1",
                "interviewer_employee_id": "E2",
                "interviewer_employee_sk": 101,
                "interview_type": "onsite",
                "scheduled_date_key": 20250106,
                "final_status": "completed",
                "interviewer_weekly_load": 1,
            },  # no feedback yet: against both SLAs
            {
                "interview_id": "I2",
                "interviewer_employee_id": "E1",
                "interviewer_employee_sk": 100,
                "interview_type": "phone_screen",
                "scheduled_date_key": 20250107,
                "final_status": "cancelled",
                "reschedule_count": 1,
                "interviewer_weekly_load": 5,
                "is_overloaded": True,
            },
            {
                "interview_id": "I3",
                "interviewer_employee_id": "E1",
                "interviewer_employee_sk": 100,
                "interview_type": "phone_screen",
                "scheduled_date_key": 20250108,
                "final_status": "no_show_candidate",
                "interviewer_weekly_load": 5,
                "is_overloaded": True,
            },
        ],
    )
    for name in gold.TABLES:  # the rest exist, empty
        if not (tmp_path / "state" / "current" / "gold" / f"{name}.json").exists():
            write_gold(tmp_path, name, "v1", [])
    with psycopg.connect(fresh_db, autocommit=True) as conn:
        conn.execute("SET TIME ZONE 'UTC'")
        load.load(conn, LocalLake.at(LakePaths.from_root(tmp_path)), list(gold.TABLES), "m1")
        assert metrics.refresh(conn) == [f"metrics.{p.stem}" for p in metrics.files()]
        yield conn


def rows(conn: psycopg.Connection[Any], query: str) -> list[tuple[Any, ...]]:
    return conn.execute(query.encode()).fetchall()


def test_m01_dates_each_hire_by_its_decision(wh: psycopg.Connection[Any]) -> None:
    assert rows(
        wh,
        (
            "SELECT application_id, decision_week, org, channel, is_internal, days_to_hire "
            "FROM metrics.m01_time_to_hire ORDER BY 1"
        ),
    ) == [
        ("a1", date(2025, 2, 3), "eng", "referral", False, 28.5),
        ("a5", date(2025, 3, 10), "eng", "referral", True, 9.0),
    ]


def test_m02_counts_filled_reqs_that_arent_evergreen(wh: psycopg.Connection[Any]) -> None:
    assert rows(wh, "SELECT req_id, fill_week, days_to_fill FROM metrics.m02_time_to_fill") == [
        ("R7", date(2025, 2, 3), 30)
    ]


def test_m03_counts_each_cohort_by_stage_and_maturity(wh: psycopg.Connection[Any]) -> None:
    found = rows(
        wh,
        (
            "SELECT cohort_week, is_internal, applied, recruiter_screen, offer, hired, is_mature "
            "FROM metrics.m03_stage_conversion ORDER BY 1, 2"
        ),
    )
    assert found == [
        (date(2025, 1, 6), False, 3, 1, 2, 1, True),  # a1, a3, a4: 2025-01-12 + 60 <= 2025-03-31
        (date(2025, 1, 6), True, 1, 0, 1, 0, True),  # a2
        (date(2025, 3, 3), True, 1, 0, 1, 1, False),  # a5: too young to judge
    ]


def test_m04_counts_each_interviewer_week_without_cancellations(
    wh: psycopg.Connection[Any],
) -> None:
    assert rows(
        wh,
        (
            "SELECT interviewer_employee_id, week, org, interviews, is_overloaded "
            "FROM metrics.m04_interviewer_load ORDER BY 1"
        ),
    ) == [
        ("E1", date(2025, 1, 6), "eng", 5, True),
        ("E2", date(2025, 1, 6), "ops", 1, False),
    ]


def test_m05_counts_missing_feedback_against_the_sla(wh: psycopg.Connection[Any]) -> None:
    assert rows(
        wh,
        (
            "SELECT interviewer_employee_id, feedback_latency_hours, within_24h, within_48h "
            "FROM metrics.m05_feedback_sla ORDER BY 1"
        ),
    ) == [
        ("E1", 10.0, True, True),
        ("E2", None, False, False),
    ]


def test_m06_counts_each_interview_once(wh: psycopg.Connection[Any]) -> None:
    assert rows(
        wh,
        (
            "SELECT interview_type, interviews, rescheduled, cancelled, candidate_no_shows,"
            " interviewer_no_shows FROM metrics.m06_interview_disruption ORDER BY 1"
        ),
    ) == [
        ("onsite", 1, 0, 0, 0, 0),  # I1 has two interviewers, counted once
        ("phone_screen", 2, 1, 1, 1, 0),
    ]


def test_m07_buckets_offers_by_whole_days_to_offer(wh: psycopg.Connection[Any]) -> None:
    # Sorted here, not in SQL: Postgres orders text by the database's collation.
    assert sorted(
        rows(
            wh,
            (
                "SELECT days_to_offer, is_internal, accepted, declined "
                "FROM metrics.m07_offer_acceptance"
            ),
        )
    ) == [
        ("31-45", True, 0, 1),  # a2: 2025-01-06 to 2025-02-20 is 45 days
        ("<=30", False, 1, 0),  # a1: 26 days
        ("<=30", True, 1, 0),  # a5: 7 days
        (">60", False, 1, 0),  # a3, a no-start: its offer was accepted, 65 days in
    ]


def test_m08_counts_starts_that_have_happened(wh: psycopg.Connection[Any]) -> None:
    assert rows(
        wh, "SELECT start_month, org, hires, internal_hires FROM metrics.m08_internal_fill_rate"
    ) == [
        (date(2025, 2, 1), "eng", 1, 0)  # a5 starts 2025-04-10, after the data's newest event
    ]


def test_the_refresh_command_lists_its_views(
    fresh_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from hirestream.cli import app
    from tests.cli import cli_runner, plain

    monkeypatch.setenv("HIRESTREAM_WAREHOUSE_DSN", fresh_db)
    result = cli_runner().invoke(app, ["metrics", "refresh"])
    assert result.exit_code == 0, result.output
    out = plain(result.output)
    assert f"views: {len(metrics.files())}" in out and "metrics.m01_time_to_hire" in out
