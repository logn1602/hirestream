"""The metrics views on Postgres fixtures (SPEC §13, §19): hand-made gold loaded into a fresh
warehouse, the views refreshed, each view's rows against values worked out by hand."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest

from hirestream.dashboards import questions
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
            # E1 is promoted from L3 to L4 on 2025-02-15; E2 stays in ops at L2.
            {
                "employee_sk": 100,
                "employee_id": "E1",
                "org": "eng",
                "job_level": "L3",
                "employment_status": "active",
                "effective_from": date(2025, 1, 1),
                "effective_to": date(2025, 2, 15),
                "_first_seen_date": date(2025, 1, 1),
            },
            {
                "employee_sk": 101,
                "employee_id": "E2",
                "org": "ops",
                "job_level": "L2",
                "employment_status": "active",
                "effective_from": date(2024, 6, 1),
                "effective_to": date(9999, 12, 31),
                "_first_seen_date": date(2025, 1, 1),
            },
            {
                "employee_sk": 102,
                "employee_id": "E1",
                "org": "eng",
                "job_level": "L4",
                "employment_status": "active",
                "effective_from": date(2025, 2, 15),
                "effective_to": date(9999, 12, 31),
                "_first_seen_date": date(2025, 1, 1),
            },
        ],
    )
    write_gold(
        tmp_path,
        "fct_employee_movement",
        "v1",
        [
            {
                "employee_id": "E1",
                "movement_date_key": 20250215,
                "movement_type": "promotion",
                "from_org": "eng",
                "from_job_level": "L3",
                "to_employee_sk": 102,
            },
            {
                "employee_id": "E2",
                "movement_date_key": 20250310,
                "movement_type": "internal_transfer",
                "from_org": "ops",
                "from_job_level": "L2",
                "to_employee_sk": 101,
            },
        ],
    )
    write_gold(
        tmp_path,
        "fct_jobboard_event",
        "v1",
        [
            {
                "event_id": "j1",
                "event_type": "job_view",
                "device_type": "mobile",
                "event_date_key": 20250106,
            },
            {
                "event_id": "j2",
                "event_type": "apply_start",
                "device_type": "mobile",
                "event_date_key": 20250106,
            },
            {
                "event_id": "j3",
                "event_type": "job_view",
                "device_type": "mobile",
                "event_date_key": 20250106,
                "is_suspected_bot": True,
            },
        ],
    )
    write_gold(
        tmp_path,
        "agg_jobboard_req_daily",
        "v1",
        [
            {
                "requisition_sk": 7,
                "event_date_key": 20250106,
                "views": 5,
                "apply_starts": 2,
                "apply_submits": 1,
                "bot_views_excluded": 3,
            }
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


def test_m09_averages_headcount_over_each_complete_month(wh: psycopg.Connection[Any]) -> None:
    found = rows(
        wh,
        "SELECT month, org, job_level, round(CAST(average_headcount AS numeric), 3), transfers,"
        " promotions FROM metrics.m09_internal_mobility ORDER BY 1, 2, 3",
    )
    assert [(m, o, lvl, float(h), t, p) for m, o, lvl, h, t, p in found] == [
        (date(2025, 1, 1), "eng", "L3", 1.0, 0, 0),
        (date(2025, 1, 1), "ops", "L2", 1.0, 0, 0),  # E2's days before 2025-01-01 don't count
        (date(2025, 2, 1), "eng", "L3", 0.5, 0, 1),  # 14 of 28 days, then promoted out of L3
        (date(2025, 2, 1), "eng", "L4", 0.5, 0, 0),
        (date(2025, 2, 1), "ops", "L2", 1.0, 0, 0),
        (date(2025, 3, 1), "eng", "L4", 1.0, 0, 0),
        (date(2025, 3, 1), "ops", "L2", 1.0, 1, 0),  # April isn't complete as of 2025-03-31
    ]


def test_m10_counts_the_funnel_without_bots(wh: psycopg.Connection[Any]) -> None:
    assert rows(
        wh,
        "SELECT week, device_type, events, bot_events, views, apply_starts, apply_submits"
        " FROM metrics.m10_jobboard_funnel",
    ) == [(date(2025, 1, 6), "mobile", 3, 1, 1, 1, 0)]
    assert rows(
        wh,
        "SELECT week, req_id, views, apply_starts, apply_submits, bot_views_excluded"
        " FROM metrics.m10_requisition_views",
    ) == [(date(2025, 1, 6), "R7", 5, 2, 1, 3)]


def test_m11_shows_every_load_and_its_duration(wh: psycopg.Connection[Any]) -> None:
    found = rows(wh, "SELECT count(*), min(seconds) >= 0 FROM metrics.m11_load_durations")
    assert found == [(len(gold.TABLES), True)]
    assert rows(wh, "SELECT count(*) FROM metrics.m11_dq_results") == [(0,)]  # no gate ran


# The dashboards' questions (SPEC §14, ADR-0036) run against the same warehouse. As of
# 2025-03-31, a Monday and a month's last day: the week of Mar 31 isn't complete, March is.


def test_every_dashboard_question_runs_and_returns_its_axes(wh: psycopg.Connection[Any]) -> None:
    for board in questions.dashboards():
        for card in board.cards():
            cur = wh.execute(card.sql.encode())
            assert cur.description is not None, card.name
            cols = {d.name for d in cur.description}
            wanted = {c for c in (card.x, *card.y, card.year_ago) if c is not None}
            assert wanted <= cols, (card.name, wanted - cols)


def series(metric: str) -> questions.Series:
    return next(s for s in questions.WBR_SERIES if s.metric == metric)


def test_the_wbr_windows_end_at_the_last_complete_period(wh: psycopg.Connection[Any]) -> None:
    m01 = series("M01")
    # Weeks after Feb 10 up to Mar 24: a5's decision week (Mar 10) is in, a1's (Feb 3) out.
    assert rows(wh, m01.sql("week")) == [(date(2025, 3, 10), 9.0, 9.0, None)]
    assert rows(wh, m01.sql("month")) == [
        (date(2025, 2, 1), 28.5, 28.5, None),
        (date(2025, 3, 1), 9.0, 9.0, None),
    ]


def test_m03s_windows_end_at_the_newest_mature_week(wh: psycopg.Connection[Any]) -> None:
    # Mature means week + 66 days <= Mar 31: the newest mature week is Jan 20, so the window
    # holds the Jan 6 cohort (4 applied, 1 screened, 3 offers, 1 hired) but not Mar 3's.
    m03 = series("M03")
    found = rows(wh, m03.sql("week"))
    assert [r[0] for r in found] == [date(2025, 1, 6)]
    ratios = [None if v is None else round(float(v), 4) for v in found[0][1:]]
    assert ratios == [0.25, 0.25, 0.0, None, None, 0.3333, None]
    # January's weeks (by their Thursdays) run to Jan 27, not mature yet: no complete month.
    assert rows(wh, m03.sql("month")) == []


def test_the_tile_reads_the_same_period_a_year_before(wh: psycopg.Connection[Any]) -> None:
    wh.execute(
        "CREATE VIEW metrics.t_series AS SELECT * FROM (VALUES"
        " (DATE '2024-03-25', DATE '2024-03-01', 4),"
        " (DATE '2025-03-17', DATE '2025-03-01', 2),"
        " (DATE '2025-03-24', DATE '2025-03-01', 3)) AS t(week, month, n)"
    )
    s = questions.Series("T", "Test", "t_series", (("n", "sum(v.n)"),), "v.week", "v.month", "")
    assert rows(wh, s.sql("week")) == [(date(2025, 3, 17), 2, None), (date(2025, 3, 24), 3, 4)]
    assert rows(wh, s.sql("month")) == [(date(2025, 3, 1), 5, 4)]


def test_pipeline_health_takes_each_checks_latest_result(wh: psycopg.Connection[Any]) -> None:
    wh.execute(
        "INSERT INTO ops.dq_results (run_id, layer, attempt, check_id, table_name, status,"
        " observed_value, threshold, executed_at) VALUES"
        " ('r1', 'silver', 'a1', 'S-JB-02', 'silver.jobboard_events', 'fail', 0.02, 0.01,"
        "  '2025-04-01 01:00+00'),"
        " ('r1', 'silver', 'a1', 'S-SCH-05', 'silver.scheduling_events', 'pass', 3, 26,"
        "  '2025-04-01 01:00+00'),"
        " ('r2', 'silver', 'a1', 'S-JB-02', 'silver.jobboard_events', 'pass', 0.004, 0.01,"
        "  '2025-04-01 02:00+00'),"
        " ('r2', 'silver', 'a1', 'S-ATS-04', 'silver.ats_applications', 'warn', 2, 0,"
        "  '2025-04-01 02:00+00')"
    )
    cards = questions.HEALTH_CARDS
    two = datetime(2025, 4, 1, 2, tzinfo=UTC)
    assert rows(wh, cards["status"].sql) == [("silver", 2, 1, 0, two)]
    failures = rows(wh, cards["failures"].sql)
    assert [(r[2], r[3], r[4]) for r in failures] == [
        ("r2", "S-ATS-04", "warn"),
        ("r1", "S-JB-02", "fail"),
    ]
    rates = rows(wh, cards["freshness"].sql)
    assert [(r[0], r[1], r[3], r[5]) for r in rates] == [
        ("jobboard", "quarantine_rate", "r2", 0.004),
        ("scheduling", "freshness_hours", "r1", 3.0),
    ]
