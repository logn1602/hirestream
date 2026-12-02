"""A gate's run: its results and record, a retried attempt, and missing inputs (ADR-0030)."""

import json
import re
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pytest

from hirestream.dq import runner, tables
from hirestream.dq.spec import RESULT_SCHEMA, CheckSpec
from hirestream.transforms.common.lake import Lake
from tests.unit.dq.live import publish

AS_OF = datetime(2025, 3, 11, tzinfo=UTC)
STARTED = datetime(2025, 3, 11, 0, 5, 1, 250000, tzinfo=UTC)
BOARD = "silver.jobboard_events"


def spec(id_: str, type_: str, params: dict[str, Any], **changes: Any) -> CheckSpec:
    fields: dict[str, Any] = {
        "id": id_,
        "layer": "silver",
        "table": BOARD,
        "type": type_,
        "severity": "error",
        "blocking": True,
        "description": f"{id_} for the tests",
        "params": params,
    }
    return CheckSpec(**{**fields, **changes})


UNIQUE = spec("S-JB-01", "unique", {"columns": ["event_id"]})
FEW = spec("S-JB-90", "row_count_min", {"warn": 5, "fail": 1}, blocking=False)
FLOOR = spec("S-JB-91", "row_count_min", {"fail": 10}, blocking=False)
GOLD = spec("G-JB-01", "row_count_min", {"fail": 1}, layer="gold", table="gold.fct_jobboard_event")


def ticking(start: datetime = STARTED) -> Callable[[], datetime]:
    """A clock a second further on at each reading."""
    moments = (start + timedelta(seconds=n) for n in range(1000))
    return lambda: next(moments)


def window() -> tuple[date, date]:
    return date(2025, 1, 1), date(2025, 3, 31)


def check(
    lake: Lake, *specs: CheckSpec, run_id: str = "r1", start: datetime = STARTED
) -> runner.DqRun:
    return runner.run(
        lake, specs, layer="silver", run_id=run_id, as_of=AS_OF, window=window, clock=ticking(start)
    )


def test_a_run_writes_its_results_and_then_its_record(lake: Lake) -> None:
    publish(lake, {BOARD: [{"event_id": "a"}, {"event_id": "a"}, {"event_id": "b"}]})
    found = check(lake, UNIQUE, FEW, FLOOR, GOLD)
    assert found.attempt == "20250311T000501250000Z"
    assert [(r.spec.id, r.status) for r in found.results] == [
        ("S-JB-01", "fail"),
        ("S-JB-90", "warn"),
        ("S-JB-91", "fail"),
    ]  # only the silver gate's checks
    assert [r.spec.id for r in found.blocked] == ["S-JB-01"]  # S-JB-91 fails but doesn't block
    key = "ops/dq_results/r1/silver/20250311T000501250000Z"
    rows = [r.asDict() for r in lake.read_parquet(key, RESULT_SCHEMA).collect()]
    assert [(r["check_id"], r["status"], r["observed_value"], r["threshold"]) for r in rows] == [
        ("S-JB-01", "fail", 1.0, 0.0),
        ("S-JB-90", "warn", 3.0, 1.0),
        ("S-JB-91", "fail", 3.0, 10.0),
    ]
    first = rows[0]
    assert (first["run_id"], first["layer"], first["table"], first["partition"]) == (
        "r1",
        "silver",
        BOARD,
        None,
    )
    assert json.loads(first["violations_sample"]) == [{"event_id": "a", "count": 2}]
    assert rows[1]["violations_sample"] is None
    assert first["executed_at"] == datetime(2025, 3, 11, 0, 5, 2, 250000)  # naive UTC
    record = lake.read_json(f"state/dq_runs/r1/silver/{found.attempt}.json")
    assert record == found.record
    assert record == {
        "record_version": 1,
        "run_id": "r1",
        "layer": "silver",
        "attempt": found.attempt,
        "as_of": "2025-03-11T00:00:00Z",
        "logical_date": "2025-03-10",
        "started_at": "2025-03-11T00:05:01.250000Z",
        "finished_at": "2025-03-11T00:05:05.250000Z",
        "results": key,
        "checks": 3,
        "status": {"pass": 0, "warn": 1, "fail": 2},
        "blocking_failures": [{"check_id": "S-JB-01", "table": BOARD}],
    }


def test_a_retried_gate_checks_again_under_a_new_attempt(lake: Lake) -> None:
    publish(lake, {BOARD: [{"event_id": "a"}, {"event_id": "a"}]})
    first = check(lake, UNIQUE)
    assert first.blocked
    publish(lake, {BOARD: [{"event_id": "a"}]}, version="t2")  # silver was fixed
    again = check(lake, UNIQUE, start=STARTED + timedelta(minutes=5))
    assert again.attempt != first.attempt and not again.blocked
    assert lake.children("ops/dq_results/r1/silver") == [first.attempt, again.attempt]
    assert lake.read_json(runner.record_key(lake, "r1", "silver", first.attempt))["status"] == {
        "pass": 0,
        "warn": 0,
        "fail": 1,
    }


def test_a_gate_with_a_missing_input_checks_nothing(lake: Lake) -> None:
    reference = spec(
        "S-ATS-02",
        "referential",
        {"references": [{"column": "candidate_id", "table": "silver.ats_candidates"}]},
        table="silver.ats_applications",
    )
    publish(lake, {BOARD: [{"event_id": "a"}]})
    with pytest.raises(
        tables.DqInputError,
        match=re.escape(
            "no live version of silver.ats_applications, silver.ats_candidates: build them"
        ),
    ):
        check(lake, UNIQUE, reference)
    assert not lake.exists("ops/dq_results") and not lake.exists("state/dq_runs")


def test_a_gate_with_no_checks_records_that(lake: Lake) -> None:
    found = check(lake, GOLD)  # a gold check, at the silver gate
    assert found.results == () and found.record["checks"] == 0
    assert lake.read_parquet(found.record["results"], RESULT_SCHEMA).count() == 0


def test_a_table_is_read_from_its_live_version_only(lake: Lake) -> None:
    with pytest.raises(
        tables.DqInputError, match=re.escape("silver.jobboard_events has no live version yet")
    ):
        tables.read(lake, BOARD)
    with pytest.raises(
        tables.DqInputError, match=re.escape("no such table: gold.fct_nothing; choose from")
    ):
        tables.read(lake, "gold.fct_nothing")
    assert tables.schema("quarantine.hris")["reason_code"].nullable is False
    publish(lake, {BOARD: [{"event_id": "a"}]})
    assert tables.is_live(lake, BOARD) and not tables.is_live(lake, "gold.fct_interview")
    assert [r.event_id for r in tables.read(lake, BOARD).collect()] == ["a"]


def test_a_gate_is_handed_what_it_cant_read_itself(lake: Lake) -> None:
    counts = spec(
        "X-04",
        "reconciliation",
        {"sql": "SELECT rows AS left, 3 AS right FROM warehouse_counts"},
        layer="warehouse",
        table="warehouse.counts",
    )
    frame = lake.spark.createDataFrame([("dim_date", 3)], tables.PROVIDED["warehouse.counts"])
    found = runner.run(
        lake,
        [counts],
        layer="warehouse",
        run_id="w1",
        as_of=AS_OF,
        window=window,
        clock=ticking(),
        provided={"warehouse.counts": frame},
    )
    assert [(r.spec.id, r.status, r.observed) for r in found.results] == [("X-04", "pass", 0.0)]
    with pytest.raises(tables.DqInputError, match=re.escape("no live version of warehouse.counts")):
        runner.run(lake, [counts], layer="warehouse", run_id="w2", as_of=AS_OF, window=window)
    with pytest.raises(tables.DqInputError, match="comes from the warehouse"):
        tables.read(lake, "warehouse.counts")
