"""How dim_employee and fct_employee_movement reconcile with ground_truth.json (ADR-0026), shared
by the tiny test and the dev sized check.

The truth counts promotions, transfers and headcount before HRIS chaos. A change HRIS still held
back at sim_end never reaches a snapshot, so gold must equal the truth less those changes,
which the truth lists (`hris.unexported_changes`, version 3). Nothing may land in `other`.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from datetime import date, timedelta
from typing import Any

Row = Mapping[str, Any]


def month_of(key: int) -> str:
    """`movement_date_key` (yyyymmdd) to the truth's month, yyyy-mm."""
    return f"{key // 10000:04d}-{key // 100 % 100:02d}"


def employed_on(versions: Iterable[Row], day: date) -> int:
    """Employees whose version in effect on `day` is not terminated."""
    return sum(
        1
        for v in versions
        if v["employee_id"] is not None
        and v["effective_from"] <= day < v["effective_to"]
        and v["employment_status"] != "terminated"
    )


def differences(
    versions: Sequence[Row], movements: Sequence[Row], truth: Mapping[str, Any]
) -> dict[str, tuple[Any, Any]]:
    """Every check that fails, as name -> (expected, got); empty when gold reconciles."""
    unexported = truth["hris"]["unexported_changes"]
    hidden = Counter((u["kind"], u["day"][:7]) for u in unexported)
    workforce = truth["workforce"]
    found: dict[str, tuple[Any, Any]] = {}
    for kind, key, movement in (
        ("promotion", "promotions_by_month", "promotion"),
        ("transfer", "transfers_by_month", "internal_transfer"),
    ):
        expected = Counter(workforce[key])
        expected.subtract({month: n for (k, month), n in hidden.items() if k == kind})
        got = Counter(
            month_of(m["movement_date_key"]) for m in movements if m["movement_type"] == movement
        )
        if +expected != +got:
            found[key] = (dict(+expected), dict(+got))
    start = date.fromisoformat(truth["window"]["sim_start"])
    before = employed_on(versions, start - timedelta(days=1))
    if before != workforce["headcount"]["start"]:
        found["headcount at the start"] = (workforce["headcount"]["start"], before)
    current = sum(
        1
        for v in versions
        if v["employee_id"] is not None
        and v["is_current"]
        and v["employment_status"] != "terminated"
    )
    at_end = workforce["headcount"]["end"] + sum(
        1 for u in unexported if u["kind"] == "termination"
    )
    if current != at_end:
        found["headcount at the end"] = (at_end, current)
    other = sum(1 for m in movements if m["movement_type"] == "other")
    if other:
        found["other"] = (0, other)
    return found
