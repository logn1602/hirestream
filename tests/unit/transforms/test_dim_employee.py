"""dim_employee's SCD2 (SPEC §10.3, ADR-0026) against a plain-Python reference, on hand-made
snapshots: every rule has an employee here, and full and incremental builds must agree."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from datetime import UTC, date, datetime, timedelta
from itertools import pairwise
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from hirestream.transforms import dim_employee, silver_hris
from hirestream.transforms.common import keys
from hirestream.transforms.dim_employee import OPEN_END, TYPE1, TYPE2

D = date(2025, 1, 1)  # the first snapshot
DAYS = 12
HIRED = date(2024, 3, 1)
LINEAGE = {
    "_source_file": "bronze/hris/employees.csv.gz",
    "_source_line": 2,
    "_arrival_ts": datetime(2025, 1, 1, tzinfo=UTC),
    "_run_id": "s1",
    "_ingested_at": datetime(2025, 1, 1, tzinfo=UTC),
}
BASE: dict[str, Any] = {
    "org": "Eng",
    "team": "Platform",
    "role_family": "engineering",
    "job_level": "L4",
    "manager_id": "E900",
    "location_city": "Austin",
    "employment_status": "active",
    "termination_date": None,
    "job_effective_date": date(2024, 3, 1),
    "hire_date": HIRED,
    "email_hash": "h-old",
    "ats_candidate_id": None,
}
Row = dict[str, Any]


def day(n: int) -> date:
    return D + timedelta(days=n)


def rows_for(emp: str, days: Iterable[int], **attrs: Any) -> list[Row]:
    return [{**BASE, **attrs, "employee_id": emp, "snapshot_date": day(n)} for n in days]


def snapshots() -> list[Row]:
    """One employee per rule. Day 3 is a missing file: nobody has a row that day."""
    every = [n for n in range(DAYS) if n != 3]
    rows: list[Row] = []
    # A promotion exported the day it happened.
    rows += rows_for("e01", [n for n in every if n < 5])
    rows += rows_for("e01", [n for n in every if n >= 5], job_level="L5", job_effective_date=day(5))
    # A late export: seen on day 8, effective day 4.
    rows += rows_for("e02", [n for n in every if n < 8])
    rows += rows_for("e02", [n for n in every if n >= 8], team="Data", job_effective_date=day(4))
    # Clamped: effective after its snapshot (day 9 on day 6), then before the current version.
    rows += rows_for("e03", [n for n in every if n < 6])
    rows += rows_for("e03", [6, 7], location_city="Denver", job_effective_date=day(9))
    rows += rows_for(
        "e03", [n for n in every if n >= 8], location_city="Lima", job_effective_date=HIRED
    )
    # A change on the missing day appears the next day with its true date: no gap.
    rows += rows_for("e04", [0, 1, 2])
    rows += rows_for(
        "e04", [n for n in every if n >= 4], manager_id="E901", job_effective_date=day(3)
    )
    # Absent from day 4 on: the version stays current.
    rows += rows_for("e05", [0, 1, 2])
    # A change and its revert.
    rows += rows_for("e06", [0, 1, 2])
    rows += rows_for("e06", [4, 5], org="Sales", job_effective_date=day(4))
    rows += rows_for("e06", [n for n in every if n >= 6], job_effective_date=day(6))
    # Hired on day 2, first seen that day; and one with a hire date after its first snapshot.
    rows += rows_for(
        "e07", [n for n in every if n >= 2], hire_date=day(2), job_effective_date=day(2)
    )
    rows += rows_for(
        "e08", [n for n in every if n >= 1], hire_date=day(30), job_effective_date=day(30)
    )
    # Terminated on the first day: an inferred active version comes first (ADR-0026).
    dead = {"employment_status": "terminated", "termination_date": D, "job_effective_date": D}
    rows += rows_for("e09", every, hire_date=date(2024, 6, 22), **dead)
    # Terminated on sight with no termination date: nothing to split on, so step 5 applies.
    rows += rows_for("e10", [0, 1], employment_status="terminated", job_effective_date=D)
    # A Type 1 change alone (a new email hash): no new version, and every version shows it.
    rows += rows_for("e11", [n for n in every if n < 6])
    rows += rows_for("e11", [n for n in every if n >= 6], email_hash="h-new")
    # A null that moves between two attributes: a naive column hash would see no change.
    rows += rows_for("e12", [0, 1], manager_id=None, location_city="E777")
    rows += rows_for(
        "e12", [2, 4], manager_id="E777", location_city=None, job_effective_date=day(2)
    )
    # A leave and its return, then a termination, all exported on time.
    rows += rows_for("e13", [0, 1])
    rows += rows_for("e13", [2, 4], employment_status="leave", job_effective_date=day(2))
    rows += rows_for("e13", [5, 6], job_effective_date=day(5))
    terminated = {"employment_status": "terminated", "termination_date": day(7)}
    rows += rows_for("e13", [7, 8], job_effective_date=day(7), **terminated)
    # Role starts (ADR-0038). A lateral move starts a role; the new manager and city after it
    # don't.
    rows += rows_for("e14", [0, 1, 2])
    moved = {"team": "Data"}
    rows += rows_for("e14", [4, 5, 6], job_effective_date=day(4), **moved)
    managed = {**moved, "manager_id": "E901"}
    rows += rows_for("e14", [7, 8], job_effective_date=day(7), **managed)
    rows += rows_for("e14", [9, 10, 11], job_effective_date=day(9), location_city="Lima", **managed)
    # A transfer (a new team, org, role family and level at once), then a reorg that moves the
    # team to another org: only the transfer starts a role.
    transfer = {"team": "Data", "org": "Sales", "role_family": "data", "job_level": "L5"}
    rows += rows_for("e15", [n for n in every if n < 6])
    rows += rows_for("e15", [6, 7, 8, 9], job_effective_date=day(6), **transfer)
    rows += rows_for("e15", [10, 11], job_effective_date=day(10), **{**transfer, "org": "Ops"})
    # A new role family alone starts a role too.
    rows += rows_for("e16", [n for n in every if n < 5])
    rows += rows_for(
        "e16", [n for n in every if n >= 5], role_family="data", job_effective_date=day(5)
    )
    # First seen in a role that began after the hire: the version goes back to the hire, the
    # role start doesn't.
    rows += rows_for("e17", every, job_effective_date=date(2024, 9, 1))
    # A move and its revert: going back to the old team is another new role.
    rows += rows_for("e18", [0, 1, 2])
    rows += rows_for("e18", [4, 5, 6, 7], team="Data", job_effective_date=day(4))
    rows += rows_for("e18", [8, 9, 10, 11], job_effective_date=day(8))
    return rows


def frame(spark: SparkSession, rows: list[Row]) -> DataFrame:
    names = silver_hris.SCHEMA.fieldNames()
    return spark.createDataFrame(
        [tuple({**LINEAGE, **r}[n] for n in names) for r in rows], silver_hris.SCHEMA
    )


def reference(rows: list[Row]) -> tuple[list[Row], int]:
    """SPEC §10.3 with ADR-0026's split and ADR-0038's role starts, one employee at a time; and
    the clamped starts."""
    history: dict[str, list[Row]] = defaultdict(list)
    for r in rows:
        history[r["employee_id"]].append(r)
    out: list[Row] = []
    clamped = 0
    for emp, seen in history.items():
        seen.sort(key=lambda r: r["snapshot_date"])
        made: list[Row] = []
        for i, r in enumerate(seen):
            state = {c: r[c] for c in TYPE2}
            when = r["snapshot_date"]
            retro = r["job_effective_date"]
            if i == 0:
                end = r["termination_date"]
                hired = r["hire_date"]
                if r["employment_status"] == "terminated" and hired and end and hired < end <= when:
                    active = {**state, "employment_status": "active", "termination_date": None}
                    both = {"seen": when, "role_start": hired}
                    made.append({**active, "effective_from": hired, "is_inferred": True, **both})
                    made.append({**state, "effective_from": end, "is_inferred": False, **both})
                else:
                    start = hired if hired is not None and hired <= when else when
                    began = hired is not None and retro is not None and hired <= retro <= when
                    role_start = retro if began else start
                    made.append(
                        {
                            **state,
                            "effective_from": start,
                            "is_inferred": False,
                            "seen": when,
                            "role_start": role_start,
                        }
                    )
            elif state != {c: seen[i - 1][c] for c in TYPE2}:
                if retro is not None and retro <= when and retro > made[-1]["effective_from"]:
                    start = retro
                else:
                    start = when
                    clamped += retro is not None
                same_role = all(state[c] == made[-1][c] for c in dim_employee.ROLE)
                role_start = made[-1]["role_start"] if same_role else start
                made.append(
                    {
                        **state,
                        "effective_from": start,
                        "is_inferred": False,
                        "seen": when,
                        "role_start": role_start,
                    }
                )
        latest = seen[-1]
        for n, v in enumerate(made):
            to = made[n + 1]["effective_from"] if n + 1 < len(made) else OPEN_END
            out.append(
                {
                    "employee_id": emp,
                    **{c: v[c] for c in TYPE2},
                    **{c: latest[c] for c in TYPE1},
                    "effective_from": v["effective_from"],
                    "effective_to": to,
                    "is_current": to == OPEN_END,
                    "version_number": n + 1,
                    "is_inferred": v["is_inferred"],
                    "_first_seen_date": v["seen"],
                    "role_start_date": v["role_start"],
                }
            )
    return out, clamped


COMPARED = [
    "employee_id",
    *TYPE2,
    *TYPE1,
    "effective_from",
    "effective_to",
    "is_current",
    "version_number",
    "is_inferred",
    "_first_seen_date",
    "role_start_date",
]


def comparable(rows: Iterable[Row]) -> list[tuple[Any, ...]]:
    return sorted((tuple(r[c] for c in COMPARED) for r in rows), key=repr)


def real(df: DataFrame) -> list[Row]:
    return [r.asDict() for r in df.where(F.col("employee_id").isNotNull()).collect()]


@pytest.fixture(scope="module")
def full(spark: SparkSession) -> tuple[dim_employee.Built, list[Row]]:
    built = dim_employee.build(frame(spark, snapshots()))
    rows = [r.asDict() for r in built.table.collect()]
    return built, rows


def test_every_version_equals_the_reference(full: tuple[dim_employee.Built, list[Row]]) -> None:
    built, rows = full
    expected, clamped = reference(snapshots())
    assert comparable(r for r in rows if r["employee_id"] is not None) == comparable(expected)
    assert built.clamped.get["clamped"] == clamped == 2  # e03 twice


def test_the_rules_each_employee_stands_for(full: tuple[dim_employee.Built, list[Row]]) -> None:
    by_emp: dict[str, list[Row]] = defaultdict(list)
    for r in full[1]:
        if r["employee_id"] is not None:
            by_emp[r["employee_id"]].append(r)
    for versions in by_emp.values():
        versions.sort(key=lambda r: r["effective_from"])

    def starts(emp: str) -> list[date]:
        return [v["effective_from"] for v in by_emp[emp]]

    assert starts("e01") == [HIRED, day(5)]
    assert starts("e02") == [HIRED, day(4)]  # late, with its true date
    assert starts("e03") == [HIRED, day(6), day(8)]  # both clamped to their snapshot
    assert starts("e04") == [HIRED, day(3)]  # the missing day's change, no gap
    assert [v["is_current"] for v in by_emp["e05"]] == [True]  # absence closes nothing
    assert [v["org"] for v in by_emp["e06"]] == ["Eng", "Sales", "Eng"]
    assert starts("e07") == [day(2)] and starts("e08") == [day(1)]
    e09 = by_emp["e09"]
    assert [(v["employment_status"], v["is_inferred"]) for v in e09] == [
        ("active", True),
        ("terminated", False),
    ]
    assert (e09[0]["effective_from"], e09[0]["effective_to"]) == (date(2024, 6, 22), D)
    assert (e09[0]["termination_date"], e09[1]["termination_date"]) == (None, D)
    assert [(v["employment_status"], v["effective_from"]) for v in by_emp["e10"]] == [
        ("terminated", HIRED)
    ]
    assert [v["email_hash"] for v in by_emp["e11"]] == ["h-new"]  # one version, latest Type 1
    assert len(by_emp["e12"]) == 2  # the null moved: a change
    assert [v["employment_status"] for v in by_emp["e13"]] == [
        "active",
        "leave",
        "active",
        "terminated",
    ]

    def role_starts(emp: str) -> list[date]:
        return [v["role_start_date"] for v in by_emp[emp]]

    assert role_starts("e01") == [HIRED, day(5)]  # a promotion starts a role
    assert role_starts("e02") == [HIRED, day(4)]  # a late move, on its true date
    assert role_starts("e03") == [HIRED] * 3  # a new city doesn't, clamped or not
    assert role_starts("e04") == [HIRED] * 2  # nor does a new manager
    assert role_starts("e06") == [HIRED] * 3  # nor a new org
    assert role_starts("e07") == [day(2)]  # hired in the window
    assert role_starts("e09") == [date(2024, 6, 22)] * 2  # split: the hire, on both
    assert role_starts("e13") == [HIRED] * 4  # nor a leave, a return or a termination
    assert role_starts("e14") == [HIRED, day(4), day(4), day(4)]
    assert role_starts("e15") == [HIRED, day(6), day(6)]
    assert role_starts("e16") == [HIRED, day(5)]
    assert starts("e17") == [HIRED] and role_starts("e17") == [date(2024, 9, 1)]
    assert role_starts("e18") == [HIRED, day(4), day(8)]


def test_keys_and_hashes(spark: SparkSession, full: tuple[dim_employee.Built, list[Row]]) -> None:
    rows = full[1]
    assert [r["employee_sk"] for r in rows if r["employee_id"] is None] == [keys.UNKNOWN]
    unknown = next(r for r in rows if r["employee_id"] is None)
    assert {c: unknown[c] for c in dim_employee.TEXT} == dict.fromkeys(dim_employee.TEXT, "unknown")
    assert len({r["employee_sk"] for r in rows}) == len(rows)
    known = spark.createDataFrame(
        [r for r in rows if r["employee_id"] is not None], dim_employee.SCHEMA
    )
    check = known.select(
        (F.col("employee_sk") == F.xxhash64("employee_id", "effective_from")).alias("key"),
        (F.col("record_hash") == dim_employee.record_hash()).alias("hash"),
    )
    assert check.where(~F.col("key") | ~F.col("hash")).count() == 0


def build_incrementally(
    spark: SparkSession, batches: list[list[Row]], since: list[date]
) -> list[Row]:
    """Run `batches` as successive builds, each incremental from its `since` on the rows so far,
    re-reading the last result as gold does: as a table, not a lineage of plans."""
    so_far: list[Row] = []
    previous: DataFrame | None = None
    for batch, cut in zip(batches, since, strict=True):
        so_far = [r for r in so_far if r["snapshot_date"] < cut] + batch
        if previous is None:
            built = dim_employee.build(frame(spark, so_far))
        else:
            built = dim_employee.build(frame(spark, so_far), previous=previous, since=cut)
        previous = spark.createDataFrame(built.table.collect(), dim_employee.SCHEMA)
    assert previous is not None
    return real(previous)


@pytest.mark.parametrize("cuts", [[1, 4, 8], [2, 3, 6, 9], [5, 11, 12]])
def test_incremental_builds_equal_a_full_one(
    spark: SparkSession, full: tuple[dim_employee.Built, list[Row]], cuts: list[int]
) -> None:
    rows = snapshots()
    bounds = [0, *cuts, DAYS + 1]
    batches = [
        [r for r in rows if day(lo) <= r["snapshot_date"] < day(hi)] for lo, hi in pairwise(bounds)
    ]
    since = [day(lo) for lo in bounds[:-1]]
    got = build_incrementally(spark, batches, since)
    assert comparable(got) == comparable(r for r in full[1] if r["employee_id"] is not None)


def test_a_corrected_file_reprocessed_incrementally_equals_a_full_build(
    spark: SparkSession,
) -> None:
    """Day 5's file is replaced (a later revision): e01's promotion is withdrawn there, e05
    reappears. Reprocessing from day 5 must give what a full build of the corrected rows gives."""
    rows = snapshots()
    first = spark.createDataFrame(
        dim_employee.build(frame(spark, rows)).table.collect(), dim_employee.SCHEMA
    )
    corrected = [r for r in rows if r["snapshot_date"] != day(5)]
    corrected += [
        {**r, "job_level": "L4", "job_effective_date": BASE["job_effective_date"]}
        if r["employee_id"] == "e01"
        else r
        for r in rows
        if r["snapshot_date"] == day(5)
    ]
    corrected += rows_for("e05", [5])
    again = dim_employee.build(frame(spark, corrected), previous=first, since=day(5))
    whole = dim_employee.build(frame(spark, corrected))
    assert comparable(real(again.table)) == comparable(real(whole.table))
    assert comparable(real(whole.table)) == comparable(reference(corrected)[0])


def test_nothing_new_keeps_every_version(
    spark: SparkSession, full: tuple[dim_employee.Built, list[Row]]
) -> None:
    previous = spark.createDataFrame(full[1], dim_employee.SCHEMA)
    again = dim_employee.build(frame(spark, snapshots()), previous=previous, since=day(DAYS))
    assert comparable(real(again.table)) == comparable(r for r in full[1] if r["employee_id"])


def test_tasks_spread_the_comparison_and_change_nothing(
    spark: SparkSession, full: tuple[dim_employee.Built, list[Row]]
) -> None:
    # At full, the comparison's sort in the session's few partitions ran out of memory (ADR-0039).
    built = dim_employee.build(frame(spark, snapshots()), tasks=5)
    plan = built.table._jdf.queryExecution().executedPlan().toString().splitlines()
    compared = next(n for n, line in enumerate(plan) if "lag(record_hash" in line)
    below = next(line for line in plan[compared:] if "Exchange" in line)
    assert "hashpartitioning(employee_id#" in below
    assert ", 5), REPARTITION_BY_NUM" in below
    expected = (r for r in full[1] if r["employee_id"] is not None)
    assert comparable(real(built.table)) == comparable(expected)


def test_an_incremental_build_needs_both_halves(spark: SparkSession) -> None:
    with pytest.raises(ValueError, match="both"):
        dim_employee.build(frame(spark, snapshots()), since=D)
