"""Every check type on hand-made live tables (SPEC §19: "every DQ check type"; ADR-0030)."""

import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from hirestream.dq import checks, tables
from hirestream.dq.spec import CheckSpec, Outcome
from hirestream.transforms.common.lake import Lake
from tests.unit.dq.live import publish

AS_OF = datetime(2025, 3, 11, tzinfo=UTC)  # the logical date is Monday 2025-03-10
WINDOW = (date(2025, 1, 1), date(2025, 3, 31))
BOARD = "silver.jobboard_events"


def spec(type_: str, params: dict[str, Any], **changes: Any) -> CheckSpec:
    fields: dict[str, Any] = {
        "id": "S-JB-99",
        "layer": "silver",
        "table": BOARD,
        "type": type_,
        "severity": "error",
        "blocking": True,
        "description": "a test check",
        "params": params,
    }
    return CheckSpec(**{**fields, **changes})


def context(lake: Lake, as_of: datetime = AS_OF) -> checks.Context:
    return checks.Context(lake, as_of, lambda: WINDOW)


def judge(lake: Lake, check: CheckSpec, as_of: datetime = AS_OF) -> tuple[str, Outcome]:
    outcome = checks.measure(check, tables.read(lake, check.table), context(lake, as_of))
    return checks.status(check, outcome)[0], outcome


def events(*rows: dict[str, Any]) -> list[dict[str, Any]]:
    return [{"event_id": f"e{n}", **row} for n, row in enumerate(rows)]


def test_not_null_counts_the_rows_missing_any_column(lake: Lake) -> None:
    publish(
        lake,
        {BOARD: events({"visitor_id": "v"}, {"req_id": "r"}, {"req_id": "r", "visitor_id": "v"})},
    )
    count = spec("not_null", {"columns": ["req_id", "visitor_id"], "sample": ["event_id"]})
    status, outcome = judge(lake, count)
    assert (status, outcome.observed) == ("fail", 2.0)
    assert sorted(outcome.sample) == ['{"event_id":"e0"}', '{"event_id":"e1"}']
    rate = spec("not_null", {"columns": ["req_id", "visitor_id"], "measure": "rate", "fail": 0.7})
    status, outcome = judge(lake, rate)
    assert status == "pass" and outcome.observed == pytest.approx(2 / 3)


def test_unique_counts_the_extra_copies(lake: Lake) -> None:
    rows = [{"event_id": e} for e in ("a", "a", "a", "b")]
    publish(lake, {BOARD: rows})
    status, outcome = judge(lake, spec("unique", {"columns": ["event_id"]}))
    assert (status, outcome.observed) == ("fail", 2.0)
    assert [json.loads(s) for s in outcome.sample] == [{"event_id": "a", "count": 3}]
    publish(lake, {BOARD: rows[2:]}, version="t2")
    assert judge(lake, spec("unique", {"columns": ["event_id"]}))[0] == "pass"


def test_unique_aggregates_only_after_one_shuffle_per_file(lake: Lake, tmp_path: Path) -> None:
    # At full, aggregating in the scan's tasks ran the 1 GB heap out of memory (ADR-0039).
    folder = str(tmp_path / "events")
    ids = lake.spark.range(100).selectExpr("cast(id % 50 as string) AS event_id")
    ids.repartition(5).write.parquet(folder)
    df = lake.spark.read.parquet(folder)
    grouped = checks.spread(df, ["event_id"]).groupBy("event_id").count()
    plan = grouped._jdf.queryExecution().executedPlan().toString().splitlines()
    exchanges = [n for n, line in enumerate(plan) if "Exchange" in line]
    assert len(exchanges) == 1
    assert "hashpartitioning(event_id#" in plan[exchanges[0]]
    assert ", 5), REPARTITION_BY_NUM" in plan[exchanges[0]]  # a task per file
    assert not any("HashAggregate" in line for line in plan[exchanges[0] :])
    assert grouped.where("count > 1").count() == 50


def test_accepted_values_allow_nulls_unless_told_not_to(lake: Lake) -> None:
    publish(lake, {BOARD: events({"event_type": "job_view"}, {"event_type": "page_view"}, {})})
    allowed = {"values": {"event_type": ["job_view"]}}
    status, outcome = judge(lake, spec("accepted_values", allowed))
    assert (status, outcome.observed) == ("fail", 1.0)
    assert [json.loads(s) for s in outcome.sample] == [{"event_type": "page_view"}]
    strict = spec("accepted_values", {**allowed, "allow_null": False, "sample": ["event_id"]})
    assert judge(lake, strict)[1].observed == 2.0


def test_a_null_rate_counts_only_the_rows_it_is_among(lake: Lake) -> None:
    rows = events({"event_type": "job_view"}, {"event_type": "job_view", "req_id": "r"}, {})
    publish(lake, {BOARD: rows})
    found = spec(
        "null_rate_max", {"column": "req_id", "among": "event_type = 'job_view'", "fail": 0.4}
    )
    status, outcome = judge(lake, found)
    assert (status, outcome.observed) == ("fail", 0.5)
    everywhere = spec("null_rate_max", {"column": "req_id", "fail": 0.7})
    assert judge(lake, everywhere)[1].observed == pytest.approx(2 / 3)
    publish(lake, {BOARD: []}, version="t2")
    assert judge(lake, everywhere) == ("pass", Outcome(0.0))


def test_a_row_count_floor_fails_below_it_and_warns_near_it(lake: Lake) -> None:
    publish(lake, {BOARD: events({}, {}, {})})
    assert judge(lake, spec("row_count_min", {"fail": 3}))[0] == "pass"
    assert judge(lake, spec("row_count_min", {"fail": 4}))[0] == "fail"
    assert judge(lake, spec("row_count_min", {"warn": 5, "fail": 2}))[0] == "warn"


def test_freshness_is_the_hours_before_the_logical_dates_end(lake: Lake) -> None:
    publish(lake, {BOARD: events({"_arrival_ts": datetime(2025, 3, 10, 20)})})
    fresh = spec("freshness", {"column": "_arrival_ts", "fail": 26})
    assert judge(lake, fresh) == ("pass", Outcome(4.0, partition="2025-03-10"))
    late = AS_OF + timedelta(days=1)  # a day later, nothing new: 28 h before 2025-03-12
    assert judge(lake, fresh, as_of=late) == ("fail", Outcome(28.0, partition="2025-03-11"))
    advisory = spec(
        "freshness", {"column": "_arrival_ts", "fail": 26}, severity="warn", blocking=False
    )
    assert judge(lake, advisory, as_of=late)[0] == "warn"
    publish(lake, {BOARD: []}, version="t2")  # nothing at all is never fresh
    assert judge(lake, fresh) == ("fail", Outcome(None, partition="2025-03-10"))


def _mondays(lake: Lake, today: int, history: tuple[int, ...] = (100, 110, 90, 100)) -> None:
    """Events on the four Mondays before 2025-03-10, and `today` on it."""
    rows = []
    for weeks, count in enumerate((today, *history)):
        day = date(2025, 3, 10) - timedelta(days=7 * weeks)
        rows += [{"event_id": f"{day}-{n}", "event_date": day} for n in range(count)]
    publish(lake, {BOARD: rows}, version=f"t{today}")


@pytest.mark.parametrize(
    ("today", "status", "z"),
    [
        (100, "pass", 0.0),
        (145, "warn", 45 / (1.4826 * 10)),  # the MAD of (100, 110, 90, 100) is 5, floored at 10
        (160, "fail", 60 / (1.4826 * 10)),
        (0, "fail", 100 / (1.4826 * 10)),  # a day with no rows is a drop to zero
    ],
)
def test_volume_is_judged_against_the_same_weekday(
    lake: Lake, today: int, status: str, z: float
) -> None:
    _mondays(lake, today)
    found = spec("volume_anomaly", {"date_column": "event_date", "warn": 3, "fail": 4})
    got, outcome = judge(lake, found)
    assert got == status and outcome.observed == pytest.approx(z)
    assert outcome.partition == "2025-03-10"
    detail = json.loads(outcome.sample[0])
    assert detail == {
        "date": "2025-03-10",
        "rows": today,
        "median": 100,
        "mad": 10.0,
        "history": [100, 110, 90, 100],
    }


def test_volume_without_the_mad_floor_uses_the_mad(lake: Lake) -> None:
    _mondays(lake, 125)
    found = spec(
        "volume_anomaly", {"date_column": "event_date", "warn": 3, "fail": 4, "min_mad_share": 0}
    )
    assert judge(lake, found)[1].observed == pytest.approx(25 / (1.4826 * 5))


def test_volume_needs_four_weeks_of_history(lake: Lake) -> None:
    _mondays(lake, 100, history=(100, 100, 100))  # the data starts three Mondays back
    found = spec("volume_anomaly", {"date_column": "event_date", "fail": 4})
    assert judge(lake, found) == ("pass", Outcome(None, partition="2025-03-10"))
    weeks = spec("volume_anomaly", {"date_column": "event_date", "fail": 4, "history_weeks": 3})
    assert judge(lake, weeks)[1].observed == 0.0


def test_referential_counts_orphans_of_every_reference(lake: Lake) -> None:
    apps = [
        {"application_id": "a1", "candidate_id": "c1", "req_id": "r1"},
        {"application_id": "a2", "candidate_id": "c9", "req_id": "r1"},
        {"application_id": "a3", "candidate_id": "c1", "req_id": "r9"},
    ]
    publish(
        lake,
        {
            "silver.ats_applications": apps,
            "silver.ats_candidates": [{"candidate_id": "c1"}],
            "silver.ats_requisitions": [{"req_id": "r1"}],
        },
    )
    references = [
        {"column": "candidate_id", "table": "silver.ats_candidates"},
        {"column": "req_id", "table": "silver.ats_requisitions"},
    ]
    found = spec(
        "referential",
        {"references": references, "sample": ["application_id"]},
        table="silver.ats_applications",
    )
    status, outcome = judge(lake, found)
    assert (status, outcome.observed) == ("fail", 2.0)
    assert sorted((json.loads(s) for s in outcome.sample), key=lambda r: r["value"]) == sorted(
        [
            {
                "column": "candidate_id",
                "references": "silver.ats_candidates",
                "value": "c9",
                "application_id": "a2",
            },
            {
                "column": "req_id",
                "references": "silver.ats_requisitions",
                "value": "r9",
                "application_id": "a3",
            },
        ],
        key=lambda r: r["value"],
    )


def test_referential_skips_a_reference_left_empty(lake: Lake) -> None:
    candidates = [
        {"candidate_id": c, "employee_id": e} for c, e in (("c1", "E1"), ("c2", None), ("c3", "E9"))
    ]
    publish(lake, {"silver.ats_candidates": candidates})
    publish(lake, {"silver.hris_snapshots": [{"employee_id": "E1"}]})
    references = [{"column": "employee_id", "table": "silver.hris_snapshots"}]
    found = spec("referential", {"references": references}, table="silver.ats_candidates")
    status, outcome = judge(lake, found)  # c2 names no employee: only c3 is an orphan
    assert (status, outcome.observed) == ("fail", 1.0)
    assert json.loads(outcome.sample[0])["value"] == "E9"


def test_an_expression_reads_the_runs_variables_and_its_own_table(lake: Lake) -> None:
    publish(
        lake,
        {
            BOARD: events(
                {"event_ts_utc": datetime(2024, 12, 30, 23), "_arrival_ts": datetime(2025, 1, 1)},
                {"event_ts_utc": datetime(2024, 12, 31, 1), "_arrival_ts": datetime(2025, 1, 1)},
                {"event_ts_utc": datetime(2025, 3, 11, 1), "_arrival_ts": datetime(2025, 3, 10)},
                {"event_ts_utc": datetime(2025, 3, 10, 12), "_arrival_ts": datetime(2025, 3, 10)},
            )
        },
    )
    where = (
        "event_ts_utc < :sim_start - INTERVAL 1 DAY "
        "OR event_ts_utc > (SELECT max(_arrival_ts) FROM silver_jobboard_events) + INTERVAL 1 DAY"
    )
    status, outcome = judge(lake, spec("expression", {"where": where, "sample": ["event_id"]}))
    assert (status, outcome.observed) == ("fail", 2.0)
    assert sorted(json.loads(s)["event_id"] for s in outcome.sample) == ["e0", "e2"]


def test_an_expression_rate_counts_only_the_rows_it_is_among(lake: Lake) -> None:
    facts = [{"event_id": f"e{n}", "requisition_sk": sk} for n, sk in enumerate((-1, None, 5, 6))]
    publish(lake, {"gold.fct_jobboard_event": facts})
    found = spec(
        "expression",
        {
            "where": "requisition_sk = -1",
            "among": "requisition_sk IS NOT NULL",
            "sample": ["event_id"],
            "measure": "rate",
            "fail": 0.3,
        },
        id="G-JB-99",
        layer="gold",
        table="gold.fct_jobboard_event",
    )
    status, outcome = judge(lake, found)
    assert status == "fail" and outcome.observed == pytest.approx(1 / 3)


def test_a_cross_source_query_reads_every_table_it_names(lake: Lake) -> None:
    day = date(2025, 3, 10)
    publish(
        lake,
        {BOARD: events({"event_date": day}, {"event_date": day}, {"event_date": date(2025, 3, 9)})},
    )
    publish(lake, {"silver.scheduling_events": [{"event_id": "e1"}]})
    sql = (
        "SELECT event_id FROM silver_jobboard_events WHERE event_date = :logical_date "
        "AND event_id NOT IN (SELECT event_id FROM silver_scheduling_events)"
    )
    found = spec("cross_source", {"sql": sql, "tables": ["silver.scheduling_events"]})
    status, outcome = judge(lake, found)
    assert (status, outcome.observed, outcome.sample) == ("fail", 1.0, ('{"event_id":"e0"}',))


@pytest.mark.parametrize(
    ("type_", "params", "severity", "observed", "expected"),
    [
        ("unique", {"columns": ["event_id"]}, "error", 0.0, ("pass", 0.0)),
        ("unique", {"columns": ["event_id"]}, "error", 1.0, ("fail", 0.0)),
        ("unique", {"columns": ["event_id"], "fail": 3}, "error", 3.0, ("pass", 3.0)),  # inclusive
        ("unique", {"columns": ["event_id"], "warn": 1, "fail": 3}, "error", 2.0, ("warn", 3.0)),
        ("unique", {"columns": ["event_id"]}, "warn", 5.0, ("warn", 0.0)),  # severity warn
        ("row_count_min", {"fail": 3}, "error", 3.0, ("pass", 3.0)),
        ("row_count_min", {"fail": 3}, "error", 2.0, ("fail", 3.0)),
        ("volume_anomaly", {"date_column": "event_date", "fail": 4}, "error", None, ("pass", 4.0)),
        ("freshness", {"column": "_arrival_ts", "fail": 26}, "error", None, ("fail", 26.0)),
    ],
)
def test_status_turns_an_observed_value_into_a_verdict(
    type_: str,
    params: dict[str, Any],
    severity: str,
    observed: float | None,
    expected: tuple[str, float],
) -> None:
    found = spec(type_, params, severity=severity, blocking=severity == "error")
    assert checks.status(found, Outcome(observed)) == expected


def test_markers_are_named_parameters_not_casts() -> None:
    assert checks.markers("x < :sim_start - INTERVAL 1 DAY AND y = :logical_date") == {
        "sim_start",
        "logical_date",
    }
    assert checks.markers("SELECT x::int, '12:30' FROM t") == set()


def test_the_window_is_read_only_when_a_query_needs_it(lake: Lake) -> None:
    def window() -> tuple[date, date]:
        raise AssertionError("read the window")

    found = checks.Context(lake, AS_OF, window)
    assert found.variables(["as_of", "logical_date", "other"]) == {
        "as_of": AS_OF,
        "logical_date": date(2025, 3, 10),
    }
    with pytest.raises(AssertionError, match="read the window"):
        found.variables(["sim_end"])


@pytest.mark.parametrize(
    ("as_of", "logical"),
    [
        (datetime(2025, 3, 11, tzinfo=UTC), date(2025, 3, 10)),
        (datetime(2025, 3, 11, 23, 59, tzinfo=UTC), date(2025, 3, 10)),
        (datetime.fromisoformat("2025-03-10T22:00:00-05:00"), date(2025, 3, 10)),  # 03:00 UTC
    ],
)
def test_the_logical_date_is_the_day_before_as_ofs_utc_date(
    lake: Lake, as_of: datetime, logical: date
) -> None:
    assert context(lake, as_of).logical_date == logical


@pytest.mark.parametrize(
    ("measure", "left", "right", "gap"),
    [
        ("difference", 7, 5, 2.0),
        ("difference", 5, 7, 2.0),
        ("relative", 9, 10, 0.1),
        ("relative", 11, 10, 0.1),
        ("share", 3, 1000, 0.003),
        ("share", 0, 0, 0.0),  # nothing out of nothing
        ("relative", 0, 0, 0.0),
        ("share", 1, 0, float("inf")),  # something out of nothing
        ("relative", 2, 0, float("inf")),
    ],
)
def test_a_reconciliation_is_judged_by_its_widest_gap(
    lake: Lake, measure: str, left: int, right: int, gap: float
) -> None:
    publish(lake, {BOARD: []})
    # 'b' is (0, 0): no gap by any measure, so the widest gap is always 'a''s.
    sql = f"SELECT 'a' AS name, {left} AS left, {right} AS right UNION ALL SELECT 'b', 0, 0"
    found = spec("reconciliation", {"sql": sql, "measure": measure, "fail": 5})
    status, outcome = judge(lake, found)
    assert outcome.observed == pytest.approx(gap)
    assert status == ("fail" if gap > 5 else "pass")
    first = json.loads(outcome.sample[0])
    assert first["name"] == ("a" if gap > 0 else first["name"])  # the widest gap comes first


def test_a_reconciliation_without_a_threshold_fails_on_any_gap(lake: Lake) -> None:
    publish(lake, {BOARD: []})
    sql = "SELECT 3 AS left, 3 AS right UNION ALL SELECT 4, 5"
    status, outcome = judge(lake, spec("reconciliation", {"sql": sql}))
    assert (status, outcome.observed) == ("fail", 1.0)
    assert [json.loads(s) for s in outcome.sample] == [
        {"left": 4, "right": 5, "gap": 1.0},
        {"left": 3, "right": 3, "gap": 0.0},
    ]


@pytest.mark.parametrize(
    ("rows", "status", "observed"),
    [
        ([(2, 100)], "warn", 0.02),  # past the fail line on too few: a warning
        ([(3, 100)], "fail", 0.03),  # at the floor: it fails
        ([(2, 1000)], "pass", 0.002),  # under every line
        ([(1, 10), (5, 200)], "fail", 0.1),  # the widest gap is too small to fail, another isn't
        ([(1, 10), (2, 200)], "warn", 0.1),
    ],
)
def test_min_left_to_fail_turns_a_failure_on_too_few_into_a_warning(
    lake: Lake, rows: list[tuple[int, int]], status: str, observed: float
) -> None:
    publish(lake, {BOARD: []})
    sql = " UNION ALL ".join(f"SELECT {left} AS left, {right} AS right" for left, right in rows)
    params = {"sql": sql, "measure": "share", "fail": 0.01, "min_left_to_fail": 3}
    # No warning line is set: a warning here comes from the floor alone.
    found, outcome = judge(lake, spec("reconciliation", params))
    assert found == status
    assert outcome.observed == pytest.approx(observed)


def test_a_reconciliation_with_nothing_to_reconcile_passes(lake: Lake) -> None:
    publish(lake, {BOARD: []})
    sql = "SELECT left, right FROM VALUES (1, 2) AS t(left, right) WHERE :run_id = 'r9'"
    found = spec("reconciliation", {"sql": sql})
    assert judge(lake, found) == ("pass", Outcome(None))
    ctx = checks.Context(lake, AS_OF, lambda: WINDOW, run_id="r9")
    assert checks.measure(found, ctx.read(BOARD), ctx).observed == 1.0  # the run's own: judged


def test_a_run_reads_each_table_once(lake: Lake) -> None:
    publish(lake, {BOARD: [{"event_id": "a"}]})
    ctx = context(lake)
    assert ctx.read(BOARD) is ctx.read(BOARD)
    assert ctx.variables(["run_id"]) == {"run_id": ""}
