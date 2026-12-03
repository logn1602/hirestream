"""CheckSpec refuses a check its type can't run (ADR-0030)."""

import re
from typing import Any

import pytest

from hirestream.dq.spec import CheckSpec, check_catalog


def spec(**changes: Any) -> CheckSpec:
    fields: dict[str, Any] = {
        "id": "S-JB-01",
        "layer": "silver",
        "table": "silver.jobboard_events",
        "type": "unique",
        "severity": "error",
        "blocking": True,
        "description": "event_id is unique",
        "params": {"columns": ["event_id"]},
    }
    return CheckSpec(**{**fields, **changes})


def test_a_check_names_every_table_it_reads_once() -> None:
    references = [
        {"column": "candidate_id", "table": "silver.ats_candidates"},
        {"column": "req_id", "table": "silver.ats_requisitions"},
        {"column": "candidate_id", "table": "silver.ats_candidates", "to_column": "candidate_id"},
    ]
    found = spec(
        table="silver.ats_applications", type="referential", params={"references": references}
    )
    assert found.reads == (
        "silver.ats_applications",
        "silver.ats_candidates",
        "silver.ats_requisitions",
    )
    query = spec(type="cross_source", params={"sql": "SELECT 1", "tables": ["gold.dim_date"]})
    assert query.reads == ("silver.jobboard_events", "gold.dim_date")


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"id": "SJB1"}, "an id looks like S-JB-01 or X-01"),
        ({"id": "X-JB-01"}, "an id looks like"),
        ({"type": "bogus"}, "unknown check type 'bogus'"),
        ({"severity": "fatal"}, "severity must be one of"),
        ({"layer": "bronze"}, "layer must be one of"),
        ({"severity": "warn"}, "a warn-severity check never fails, so it can't block"),
        ({"params": {}}, "unique needs columns"),
        ({"params": {"columns": ["event_id"], "threshold": 1}}, "unique takes no threshold"),
        ({"params": {"columns": []}}, "columns must be a non-empty list of names"),
        ({"params": {"columns": "event_id"}}, "columns must be a non-empty list of names"),
        ({"params": {"columns": ["event_id"], "fail": "1"}}, "fail must be a number"),
        ({"params": {"columns": ["event_id"], "fail": True}}, "fail must be a number"),
        ({"params": {"columns": ["event_id"], "warn": 5, "fail": 1}}, "warn must come before"),
        ({"table": "silver.nothing"}, "no such table silver.nothing"),
        (
            {"type": "row_count_min", "params": {"warn": 1, "fail": 5}},
            "warn must come before fail",
        ),
        (
            {"type": "not_null", "params": {"columns": ["event_id"], "measure": "share"}},
            "measure must be one of",
        ),
        (
            {"type": "accepted_values", "params": {"values": {"event_type": []}}},
            "values maps each column to its allowed values",
        ),
        (
            {"type": "referential", "params": {"references": [{"column": "req_id"}]}},
            "a reference names its column and table",
        ),
        (
            {
                "type": "volume_anomaly",
                "params": {"date_column": "event_date", "fail": 4, "history_weeks": 0},
            },
            "history_weeks must be a positive whole number",
        ),
        ({"type": "expression", "params": {"where": "true"}}, "expression needs sample"),
        ({"type": "reconciliation", "params": {}}, "reconciliation needs sql"),
        (
            {"type": "reconciliation", "params": {"sql": "SELECT 1", "measure": "rate"}},
            "measure must be one of .'difference', 'relative', 'share'.",
        ),
        (
            {"type": "not_null", "params": {"columns": ["event_id"], "measure": "share"}},
            "measure must be one of .'count', 'rate'.",
        ),
        (
            {"type": "reconciliation", "params": {"sql": "SELECT 1", "min_left_to_fail": 3}},
            "min_left_to_fail is a positive floor under a fail line",
        ),
        (
            {
                "type": "reconciliation",
                "params": {"sql": "SELECT 1", "fail": 1, "min_left_to_fail": 0},
            },
            "min_left_to_fail is a positive floor under a fail line",
        ),
        (
            {
                "type": "reconciliation",
                "params": {"sql": "SELECT 1", "fail": 1, "min_left_to_fail": True},
            },
            "min_left_to_fail must be a number",
        ),
        (
            {"type": "unique", "params": {"columns": ["event_id"], "min_left_to_fail": 3}},
            "unique takes no min_left_to_fail",
        ),
    ],
)
def test_a_check_its_type_cant_run_is_refused(changes: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        spec(**changes)


def test_a_row_count_floor_warns_above_where_it_fails() -> None:
    found = spec(type="row_count_min", params={"warn": 10, "fail": 5})
    assert found.params == {"warn": 10, "fail": 5}


def test_a_catalog_names_each_check_once_per_table() -> None:
    check_catalog([spec(), spec(table="silver.scheduling_events")])
    with pytest.raises(
        ValueError, match=re.escape("S-JB-01 is declared twice for silver.jobboard_events")
    ):
        check_catalog([spec(), spec(description="again")])
