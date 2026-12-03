"""fct_employee_movement's types, dates and ATS matching (SPEC §10.4, ADR-0026), on hand-made
dim_employee versions."""

from __future__ import annotations

from datetime import date, timedelta
from itertools import count
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession

from hirestream.transforms import dim_employee, fct_employee_movement
from hirestream.transforms.dim_employee import OPEN_END

W0 = date(2025, 1, 1)  # the window's start
BEFORE = date(2020, 1, 1)  # hired before the data begins
BASE: dict[str, Any] = {
    "org": "Eng",
    "team": "Platform",
    "role_family": "engineering",
    "job_level": "L4",
    "manager_id": "E900",
    "location_city": "Austin",
    "employment_status": "active",
}
KEYS = count(1)


def jan(n: int) -> date:
    return W0 + timedelta(days=n - 1)


def versions(emp: str, *steps: tuple[date, dict[str, Any]]) -> list[dict[str, Any]]:
    """dim_employee rows for one employee: each step is (effective_from, changed attributes),
    applied on top of the step before."""
    rows: list[dict[str, Any]] = []
    attrs = dict(BASE)
    for n, (start, change) in enumerate(steps):
        attrs = {**attrs, **change}
        end = steps[n + 1][0] if n + 1 < len(steps) else OPEN_END
        rows.append(
            {
                "employee_sk": next(KEYS),
                "employee_id": emp,
                **{c: attrs.get(c) for c in dim_employee.TYPE2},
                "hire_date": steps[0][0],
                "email_hash": None,
                "ats_candidate_id": None,
                "effective_from": start,
                "effective_to": end,
                "is_current": end == OPEN_END,
                "version_number": n + 1,
                "record_hash": 0,
                "is_inferred": bool(change.get("_inferred")),
                "_first_seen_date": start,
                "role_start_date": None,  # the movement fact doesn't read it
            }
        )
    return rows


def frame(spark: SparkSession, rows: list[dict[str, Any]]) -> DataFrame:
    names = dim_employee.SCHEMA.fieldNames()
    return spark.createDataFrame([tuple(r[n] for n in names) for r in rows], dim_employee.SCHEMA)


VERSIONS = [
    *versions("m01", (BEFORE, {}), (jan(10), {"job_level": "L5"})),
    *versions("m02", (jan(5), {})),
    *versions(
        "m03", (BEFORE, {}), (jan(12), {"employment_status": "terminated", "job_level": "L3"})
    ),
    *versions(
        "m04",
        (BEFORE, {}),
        (jan(3), {"employment_status": "leave"}),
        (jan(9), {"employment_status": "active"}),
    ),
    *versions("m05", (BEFORE, {}), (jan(4), {"employment_status": "leave", "job_level": "L5"})),
    *(
        row
        for i in range(5)
        for row in versions(f"r{i}", (BEFORE, {"team": "Core"}), (jan(15), {"org": "Sales"}))
    ),
    *(
        row
        for i in range(4)
        for row in versions(f"q{i}", (BEFORE, {"team": "Edge"}), (jan(15), {"org": "Sales"}))
    ),
    *versions("m06", (BEFORE, {}), (jan(20), {"team": "Data"}), (jan(23), {"manager_id": "E901"})),
    *versions("m07", (BEFORE, {}), (jan(10), {"job_level": "L5"})),
    *versions("m08", (BEFORE, {}), (jan(11), {"team": "Data"})),
    *versions("m09", (BEFORE, {}), (jan(11), {"manager_id": "E902"})),
    *versions("m10", (BEFORE, {}), (jan(11), {"location_city": "Lima"})),
    *versions("m11", (BEFORE, {}), (jan(11), {"role_family": "design"})),
    *versions(
        "m12",
        (date(2024, 6, 22), {"_inferred": True}),
        (W0, {"employment_status": "terminated", "termination_date": W0}),
    ),
    *versions("m13", (BEFORE, {}), (jan(25), {"team": "Data", "job_level": "L5"})),
]
HIRES = [  # (employee_id, application_id, start_date)
    ("m06", "A1", jan(18)),  # two days from the transfer: matched; the manager change isn't
    ("m07", "A2", jan(2)),  # eight days from the promotion: too far
    ("m13", "A3", jan(25)),  # a transfer with a promotion is a transfer
]


@pytest.fixture(scope="module")
def movements(spark: SparkSession) -> dict[tuple[str, int], dict[str, Any]]:
    hires = spark.createDataFrame(
        HIRES, "employee_id string, application_id string, start_date date"
    )
    built = fct_employee_movement.build(frame(spark, VERSIONS), hires, W0)
    assert built.schema.fieldNames() == fct_employee_movement.SCHEMA.fieldNames()
    rows = [r.asDict() for r in built.collect()]
    by = {(r["employee_id"], r["movement_date_key"]): r for r in rows}
    assert len(by) == len(rows)  # one movement per employee and day here
    return by


def key(day: date) -> int:
    return int(day.strftime("%Y%m%d"))


def test_each_transition_gets_the_first_type_that_matches(
    movements: dict[tuple[str, int], dict[str, Any]],
) -> None:
    got = {(emp, day): r["movement_type"] for (emp, day), r in movements.items()}
    expected = {
        ("m01", key(jan(10))): "promotion",
        ("m02", key(jan(5))): "new_hire",
        ("m03", key(jan(12))): "termination",
        ("m04", key(jan(3))): "leave_start",
        ("m04", key(jan(9))): "leave_end",
        ("m05", key(jan(4))): "leave_start",  # pinned: a leave change wins over a job change
        **{(f"r{i}", key(jan(15))): "reorg_move" for i in range(5)},
        **{(f"q{i}", key(jan(15))): "lateral_move" for i in range(4)},  # four aren't a reorg
        ("m06", key(jan(20))): "internal_transfer",
        ("m06", key(jan(23))): "manager_change",
        ("m07", key(jan(10))): "promotion",
        ("m08", key(jan(11))): "lateral_move",
        ("m09", key(jan(11))): "manager_change",
        ("m10", key(jan(11))): "location_change",
        ("m11", key(jan(11))): "other",
        ("m12", key(W0)): "termination",
        ("m13", key(jan(25))): "internal_transfer",
    }
    assert got == expected


def test_the_leave_types_come_right_after_termination() -> None:
    order = fct_employee_movement.TYPES
    assert order[:3] == ("termination", "leave_start", "leave_end")
    assert order[-1] == "other"


def test_a_transition_carries_both_sides_and_what_changed(
    movements: dict[tuple[str, int], dict[str, Any]],
) -> None:
    move = movements[("m06", key(jan(20)))]
    assert (move["from_team"], move["to_team"], move["from_org"], move["to_org"]) == (
        "Platform",
        "Data",
        "Eng",
        "Eng",
    )
    flags = {f: move[f] for f, _ in fct_employee_movement.FLAGS}
    assert flags == {
        "org_changed": False,
        "team_changed": True,
        "level_changed": False,
        "manager_changed": False,
        "location_changed": False,
    }
    assert (move["via_internal_application"], move["application_id"]) == (True, "A1")
    m06 = sorted(
        (r for r in VERSIONS if r["employee_id"] == "m06"), key=lambda r: r["effective_from"]
    )
    assert (move["from_employee_sk"], move["to_employee_sk"]) == (
        m06[0]["employee_sk"],
        m06[1]["employee_sk"],
    )
    follow = movements[("m06", key(jan(23)))]
    assert (follow["via_internal_application"], follow["application_id"]) == (False, None)


def test_a_hire_has_no_from_side(movements: dict[tuple[str, int], dict[str, Any]]) -> None:
    hire = movements[("m02", key(jan(5)))]
    assert hire["from_employee_sk"] is None and hire["from_org"] is None
    assert hire["to_org"] == "Eng"
    assert not any(hire[f] for f, _ in fct_employee_movement.FLAGS)
    assert not [
        m for (emp, _), m in movements.items() if emp == "m01" and m["movement_type"] == "new_hire"
    ]


def test_internal_hires_come_from_hired_internal_applications(spark: SparkSession) -> None:
    applications = spark.createDataFrame(
        [("A1", "C1", "hired"), ("A2", "C2", "hired"), ("A3", "C1", "rejected")],
        "application_id string, candidate_id string, status string",
    )
    offers = spark.createDataFrame(
        [("A1", "accepted", jan(18)), ("A2", "accepted", jan(19)), ("A3", "declined", jan(20))],
        "application_id string, status string, start_date date",
    )
    candidates = spark.createDataFrame(
        [("C1", True, "E1"), ("C2", False, None)],
        "candidate_id string, is_internal boolean, employee_id string",
    )
    got = fct_employee_movement.internal_hires(applications, offers, candidates).collect()
    assert [tuple(r) for r in got] == [("E1", "A1", jan(18))]
