"""check-ground-truth's HT3 on a hand-made warehouse (ADR-0038): each internal application by its
employee's days in role on its date, and each active version's days in the window, split on the
day its role turns long. Here a role turns long after 30 days, and the window is the first
quarter of 2025."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest

from hirestream.transforms.common.lake import LakePaths
from hirestream.transforms.dim_employee import OPEN_END
from hirestream.warehouse import connect, ground_truth, load
from hirestream.warehouse.gold_files import LocalLake
from tests.pg import integration
from tests.unit.warehouse.gold_lake import write_gold

pytestmark = [pytest.mark.integration, integration]

START, END = date(2025, 1, 1), date(2025, 3, 31)
LONG = 30  # days in a role from which an employee counts as long in it
TABLES = ["dim_date", "dim_employee", "fct_jobboard_event"]
WINDOW = {"sim_start": START.isoformat(), "sim_end": END.isoformat()}


def key(day: date) -> int:
    return int(day.strftime("%Y%m%d"))


def version(sk: int, emp: str, start: date, end: date, role: date, **more: Any) -> dict[str, Any]:
    return {
        "employee_sk": sk,
        "employee_id": emp,
        "employment_status": "active",
        "effective_from": start,
        "effective_to": end,
        "role_start_date": role,
        **more,
    }


VERSIONS = [
    {"employee_sk": -1},  # the unknown member
    # In one role since 2024-12-20, long from 2025-01-19: 18 short days, then 72 long.
    version(1, "E1", date(2020, 1, 1), OPEN_END, date(2024, 12, 20)),
    # Long in role for January (31 days); promoted on 2025-02-01, short for February (28); on
    # leave from 2025-03-01, back on 2025-03-15 in the same role, long by then (17).
    version(21, "E2", date(2020, 1, 1), date(2025, 2, 1), date(2019, 6, 1)),
    version(22, "E2", date(2025, 2, 1), date(2025, 3, 1), date(2025, 2, 1)),
    version(
        23, "E2", date(2025, 3, 1), date(2025, 3, 15), date(2025, 2, 1), employment_status="leave"
    ),
    version(24, "E2", date(2025, 3, 15), OPEN_END, date(2025, 2, 1)),
    # Hired on 2025-01-20, terminated on 2025-02-10: 21 short days.
    version(31, "E3", date(2025, 1, 20), date(2025, 2, 10), date(2025, 1, 20)),
    version(
        32,
        "E3",
        date(2025, 2, 10),
        OPEN_END,
        date(2025, 1, 20),
        employment_status="terminated",
        termination_date=date(2025, 2, 10),
    ),
]


def event(n: int, sk: int | None, on: date, kind: str = "apply_submit") -> dict[str, Any]:
    return {
        "event_id": f"ev{n}",
        "event_ts_utc": datetime(on.year, on.month, on.day, 12, tzinfo=UTC),
        "event_type": kind,
        "employee_sk": sk,
        "is_internal": sk is not None,
        "is_suspected_bot": False,
        "event_date_key": key(on),
    }


EVENTS = [
    event(1, 1, date(2025, 1, 10)),  # 21 days in role: short
    event(2, 1, date(2025, 1, 19)),  # 30 days: long from this day
    event(3, 1, date(2025, 2, 10)),  # long
    event(4, 22, date(2025, 2, 15)),  # 14 days into the new role: short
    event(5, 24, date(2025, 3, 20)),  # long
    event(6, -1, date(2025, 1, 5)),  # no version that day: unresolved
    event(7, 1, date(2025, 1, 12), kind="job_view"),  # not an application
    event(8, None, date(2025, 1, 12)),  # an external application
]


@pytest.fixture
def wh(tmp_path: Path, fresh_db: str) -> Iterator[psycopg.Connection[Any]]:
    days = [START - timedelta(days=10) + timedelta(days=n) for n in range(120)]
    write_gold(tmp_path, "dim_date", "v1", [{"date_key": key(d), "date": d} for d in days])
    write_gold(tmp_path, "dim_employee", "v1", VERSIONS)
    write_gold(tmp_path, "fct_jobboard_event", "v1", EVENTS)
    with psycopg.connect(fresh_db, autocommit=True) as conn:
        load.load(conn, LocalLake.at(LakePaths.from_root(tmp_path)), TABLES, "t1")
        yield conn


def test_each_application_and_day_counts_by_time_in_role(wh: psycopg.Connection[Any]) -> None:
    found = ground_truth.ht3_counts(connect.rows(wh), START, END, LONG)
    assert found == ground_truth.Ht3Counts(
        applications=(3, 2),
        employee_days=(72 + 31 + 17, 18 + 28 + 21),
        unresolved=1,
        no_role_start=0,
    )


def test_ht3_is_graded_against_its_band(wh: psycopg.Connection[Any]) -> None:
    truth = {
        "ratio": 0.84,
        "applications": {"long": 3, "short": 2},
        "employee_days": {"long": 120, "short": 67},
    }
    ratio = (3 / 120) / (2 / 67)
    graded = ground_truth._ht3(connect.rows(wh), truth, WINDOW, (0.5, 1.0), LONG)
    assert graded.status == "pass", graded
    what = "internal applications per employee-day, long / short in role"
    assert graded.detail.startswith(f"{what}: {ratio:.3f}, band [0.5, 1.0]; applications 3 / 2")
    assert "over 120 / 67 employee-days (truth 3 / 2 over 120 / 67)" in graded.detail
    assert graded.detail.endswith("; 1 unresolved")
    # Out of band fails where the truth's own is in band, and only warns where it isn't either.
    in_band = {**truth, "ratio": 3.0}
    assert ground_truth._ht3(connect.rows(wh), in_band, WINDOW, (2.4, 3.6), LONG).status == "fail"
    assert ground_truth._ht3(connect.rows(wh), truth, WINDOW, (2.4, 3.6), LONG).status == "warn"


def test_a_version_loaded_without_a_role_start_fails_ht3(wh: psycopg.Connection[Any]) -> None:
    wh.execute("UPDATE gold.dim_employee SET role_start_date = NULL WHERE employee_sk = 22")
    truth = {"ratio": 0.84, "applications": {}, "employee_days": {}}
    graded = ground_truth._ht3(connect.rows(wh), truth, WINDOW, (0.5, 1.0), LONG)
    assert graded.status == "fail" and graded.detail.startswith("1 active versions have no role")
