"""config/dq/checks.yaml (SPEC §12.2, ADR-0030): it loads and runs, it matches SPEC's severities,
the contracts and the generator's state machine, every check has a RUNBOOK section, and every
check fails on the violation it is there for and passes without it."""

import re
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from hirestream.config import load_dq_checks
from hirestream.dq import checks, records, runner, tables
from hirestream.dq.spec import ID, CheckSpec
from hirestream.generator.config import load_config
from hirestream.generator.run import BackfillResult
from hirestream.transforms import silver_scheduling
from hirestream.transforms.common.event_rules import SourceRules
from hirestream.transforms.common.lake import Lake
from tests.unit.dq.live import Rows, extract, publish, run_record

REPO = Path(__file__).parents[3]
CATALOG = load_dq_checks(REPO / "config" / "dq" / "checks.yaml")
AS_OF = datetime(2025, 3, 11, tzinfo=UTC)  # the logical date is Monday 2025-03-10
WINDOW = (date(2025, 1, 1), date(2025, 3, 31))
SCHEDULING, BOARD = "silver.scheduling_events", "silver.jobboard_events"
EMPLOYEES, PIPELINE = "gold.dim_employee", "gold.fct_application_pipeline"
INTERVIEWS, FACT = "gold.fct_interview", "gold.fct_jobboard_event"
OPEN = date(9999, 12, 31)


def catalog(check_id: str, table: str | None = None) -> CheckSpec:
    found = [s for s in CATALOG if s.id == check_id and table in (None, s.table)]
    assert len(found) == 1, f"{check_id} {table}: {len(found)} checks"
    return found[0]


def judge(
    lake: Lake, spec: CheckSpec, run_id: str = "p1", provided: dict[str, Any] | None = None
) -> tuple[str, float | None]:
    ctx = checks.Context(lake, AS_OF, lambda: WINDOW, run_id, provided or {})
    outcome = checks.measure(spec, ctx.read(spec.table), ctx)
    return checks.status(spec, outcome)[0], outcome.observed


def test_the_whole_catalog_runs_on_empty_tables(lake: Lake) -> None:
    """Every column a check names exists and every query compiles against the real schemas."""
    stored = [n for n in tables.names() if n not in records.VIEWS and n not in tables.PROVIDED]
    publish(lake, {name: [] for name in stored})
    counts = lake.spark.createDataFrame([], tables.PROVIDED["warehouse.counts"])
    for layer in ("silver", "gold", "warehouse"):
        found = runner.run(
            lake,
            CATALOG,
            layer=layer,
            run_id="empty",
            as_of=AS_OF,
            window=lambda: WINDOW,
            provided={"warehouse.counts": counts},
        )
        assert len(found.results) == sum(s.layer == layer for s in CATALOG) > 0


def test_queries_use_only_the_runs_variables() -> None:
    for spec in CATALOG:
        text = spec.params.get("where", "") + spec.params.get("sql", "")
        assert checks.markers(text) <= set(checks.VARIABLES), spec.id


def test_s_sch_03_allows_exactly_what_the_contracts_allow() -> None:
    # schema_version is a version, not an enum: silver quarantines a version it has no contract for.
    paths = {"event_type": "event_type", **dict(silver_scheduling.VALUES)}
    del paths["schema_version"]
    allowed: dict[str, set[str]] = {}
    for rules in SourceRules.load(silver_scheduling.SOURCE).events.values():
        for column, path in paths.items():
            rule = rules.fields.get(path)
            if rule is not None and rule.allowed is not None:
                allowed.setdefault(column, set()).update(rule.allowed)
    values = catalog("S-SCH-03").params["values"]
    assert {c: set(v) for c, v in values.items()} == allowed


def _spec_catalog() -> dict[str, tuple[str, bool]]:
    """SPEC §12.2's table: each id's severity and whether it blocks."""
    text = (REPO / "docs" / "SPEC.md").read_text(encoding="utf-8")
    section = text.split("### 12.2", 1)[1].split("**Deliberately absent", 1)[0]
    found = {}
    for line in section.splitlines():
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if len(cells) == 3 and " / " in cells[2]:
            severity, blocking = cells[2].split(" / ")
            for check_id in cells[0].split(","):
                if ID.fullmatch(check_id.strip()):
                    found[check_id.strip()] = (severity, blocking == "yes")
    return found


def test_severity_and_blocking_are_specs() -> None:
    spec = _spec_catalog()
    assert len(spec) == 36  # S-JB-03 is reserved, not listed
    for check in CATALOG:
        assert (check.severity, check.blocking) == spec[check.id], check.id


def test_every_check_has_a_runbook_section() -> None:
    text = (REPO / "docs" / "RUNBOOK.md").read_text(encoding="utf-8")
    section = text.split("\n## DQ alerts\n", 1)[1].split("\n## ", 1)[0]
    headings = set(re.findall(r"^### (\S+)$", section, flags=re.MULTILINE))
    assert {s.id for s in CATALOG} <= headings


# --- the ATS state machine ------------------------------------------------------------------


def test_s_ats_03_allows_every_change_the_generator_makes(
    lake: Lake, backfill: BackfillResult
) -> None:
    changes = backfill.simulation.ats_snapshot.changes
    rows = [
        {
            "change_id": c.change_id,
            "application_id": c.application_id,
            "from_stage": c.from_stage,
            "to_stage": c.to_stage,
            "from_status": c.from_status,
            "to_status": c.to_status,
        }
        for c in changes
    ]
    kinds = {(c.from_status, c.to_status) for c in changes}  # tiny has every kind there is
    assert kinds == {
        (None, "active"),
        ("active", "active"),
        ("active", "rejected"),
        ("active", "withdrawn"),
        ("active", "hired"),
        ("active", "offer_declined"),
        ("hired", "no_start"),
    }
    publish(lake, {"silver.ats_stage_changes": rows})
    assert judge(lake, catalog("S-ATS-03")) == ("pass", 0.0)


@pytest.mark.parametrize(
    "change",
    [
        ("applied", "onsite", "active", "active"),  # skips two stages
        ("onsite", "phone_screen", "active", "active"),  # goes back
        ("phone_screen", "phone_screen", "active", "hired"),  # hired before an offer
        ("offer", "offer", "rejected", "active"),  # reopened
        ("offer", "offer", "offer_declined", "no_start"),  # only a hire can not start
        (None, "recruiter_screen", None, "active"),  # submitted past the first stage
        ("applied", "applied", "active", "active"),  # a change that changes nothing
    ],
)
def test_s_ats_03_refuses_what_the_state_machine_cant_do(
    lake: Lake, change: tuple[str | None, ...]
) -> None:
    from_stage, to_stage, from_status, to_status = change
    row = {"change_id": 1, "from_stage": from_stage, "to_stage": to_stage}
    publish(
        lake,
        {"silver.ats_stage_changes": [{**row, "from_status": from_status, "to_status": to_status}]},
    )
    assert judge(lake, catalog("S-ATS-03")) == ("fail", 1.0)


def test_s_ats_03_allows_a_hire_that_doesnt_start(lake: Lake) -> None:
    row = {
        "from_stage": "offer",
        "to_stage": "offer",
        "from_status": "hired",
        "to_status": "no_start",
    }
    publish(lake, {"silver.ats_stage_changes": [row]})
    assert judge(lake, catalog("S-ATS-03")) == ("pass", 0.0)


# --- every check has teeth --------------------------------------------------------------------


_KEYS = {"string": "k", "bigint": 1, "date": date(2025, 3, 10)}


def _key(table: str, columns: Sequence[str]) -> dict[str, Any]:
    """One value for each of `columns`, of the column's type."""
    schema = tables.schema(table)
    return {c: _KEYS[schema[c].dataType.simpleString()] for c in columns}


@pytest.mark.parametrize(
    "spec", [s for s in CATALOG if s.type == "unique"], ids=lambda s: f"{s.id}-{s.table}"
)
def test_a_uniqueness_check_fails_on_a_second_copy(lake: Lake, spec: CheckSpec) -> None:
    key = _key(spec.table, spec.params["columns"])
    publish(lake, {spec.table: [key]})
    assert judge(lake, spec) == ("pass", 0.0)
    publish(lake, {spec.table: [key, key]}, version="t2")
    assert judge(lake, spec) == ("fail", 1.0)


@pytest.mark.parametrize(
    "spec", [s for s in CATALOG if s.type == "referential"], ids=lambda s: f"{s.id}-{s.table}"
)
def test_a_reference_check_fails_on_an_orphan(lake: Lake, spec: CheckSpec) -> None:
    refs = spec.params["references"]
    row = _key(spec.table, [r["column"] for r in refs])
    targets = {r["table"]: [_key(r["table"], [r.get("to_column", r["column"])])] for r in refs}
    publish(lake, {spec.table: [row], **targets})
    assert judge(lake, spec) == ("pass", 0.0)
    publish(lake, {spec.table: [row], **{t: [] for t in targets}}, version="t2")
    assert judge(lake, spec) == ("fail", float(len(refs)))


@pytest.mark.parametrize("column", list(catalog("S-SCH-03").params["values"]))
def test_s_sch_03_fails_on_a_value_no_contract_allows(lake: Lake, column: str) -> None:
    spec = catalog("S-SCH-03")
    good = {"event_id": "a", column: spec.params["values"][column][0]}
    publish(lake, {SCHEDULING: [good]})
    assert judge(lake, spec) == ("pass", 0.0)
    publish(lake, {SCHEDULING: [{**good, column: "made_up"}]}, version="t2")
    assert judge(lake, spec) == ("fail", 1.0)


@pytest.mark.parametrize(("check_id", "table"), [("S-SCH-05", SCHEDULING), ("S-JB-05", BOARD)])
def test_freshness_warns_after_26_hours(lake: Lake, check_id: str, table: str) -> None:
    spec = catalog(check_id)
    publish(lake, {table: [{"event_id": "a", "_arrival_ts": datetime(2025, 3, 9, 22)}]})
    assert judge(lake, spec) == ("pass", 26.0)  # 26 h before 2025-03-11 is still fresh
    publish(lake, {table: [{"event_id": "a", "_arrival_ts": datetime(2025, 3, 9, 21)}]}, "t2")
    assert judge(lake, spec) == ("warn", 27.0)  # a warning: S-SCH-05 and S-JB-05 never block


BURST = datetime(2025, 3, 7, 1)  # sent on a Friday night, then held back
MONDAY = datetime(2025, 3, 10, 4)  # arriving on the logical date


def _lines(
    tag: str, n: int, sent: datetime, arrived: datetime | None = None, every: int = 20
) -> Rows:
    """`n` scheduling lines sent `every` minutes apart from `sent`, arriving together at
    `arrived`, or each a minute after it was sent."""
    return [
        {
            "event_id": f"{tag}{i}",
            "sent_ts": sent + timedelta(minutes=every * i),
            "_arrival_ts": arrived or sent + timedelta(minutes=every * i + 1),
        }
        for i in range(n)
    ]


@pytest.mark.parametrize(
    ("rows", "expected"),
    [
        pytest.param(_lines("b", 5, BURST, MONDAY), ("warn", 1.0), id="a-burst"),
        pytest.param(_lines("b", 4, BURST, MONDAY), ("pass", None), id="four-lines"),
        pytest.param(
            _lines("b", 5, BURST, MONDAY - timedelta(days=1)), ("pass", None), id="the-day-before"
        ),
        pytest.param(
            _lines("b", 5, MONDAY - timedelta(hours=22), MONDAY), ("pass", None), id="under-a-day"
        ),
        pytest.param(
            [line for d in range(6) for line in _lines(f"s{d}", 1, BURST - timedelta(d), MONDAY)],
            ("pass", None),
            id="scattered",
        ),
        pytest.param(
            [*_lines("b", 5, BURST, MONDAY), *_lines("o", 20, BURST, every=5)],
            ("pass", 0.2),
            id="among-on-time-lines",
        ),
        pytest.param(
            [*_lines("b", 5, BURST, MONDAY), *_lines("o", 4, BURST, every=5)],
            ("warn", 5 / 9),
            id="over-half",
        ),
    ],
)
def test_s_sch_06_warns_on_a_burst_of_late_lines(
    lake: Lake, rows: Rows, expected: tuple[str, float | None]
) -> None:
    """A late burst (ADR-0056): lines sent within hours of each other that arrive together on the
    logical date, over a day late. Late lines that scatter, or are a few, or a small share of
    their window's, pass."""
    publish(lake, {SCHEDULING: rows})
    found, observed = judge(lake, catalog("S-SCH-06"))
    assert found == expected[0]  # a warning at most: S-SCH-06 never blocks
    assert observed == (None if expected[1] is None else pytest.approx(expected[1]))


@pytest.mark.parametrize(
    ("check_id", "table", "column"),
    [("S-SCH-04", SCHEDULING, "event_ts"), ("S-JB-04", BOARD, "event_ts_utc")],
)
def test_event_times_stay_near_the_window_and_the_arrivals(
    lake: Lake, check_id: str, table: str, column: str
) -> None:
    rows = [
        {"event_id": "early", column: datetime(2024, 12, 30, 23, 59)},  # before 2024-12-31
        {"event_id": "edge", column: datetime(2024, 12, 31)},
        # The newest arrival is 2025-03-10 13:00, so nothing may happen after 2025-03-11 13:00.
        {
            "event_id": "late",
            column: datetime(2025, 3, 11, 13, 1),
            "_arrival_ts": datetime(2025, 3, 10),
        },
        {
            "event_id": "ok",
            column: datetime(2025, 3, 10, 12),
            "_arrival_ts": datetime(2025, 3, 10, 13),
        },
    ]
    publish(lake, {table: rows})
    assert judge(lake, catalog(check_id)) == ("fail", 2.0)
    publish(lake, {table: rows[1:2] + rows[3:]}, version="t2")
    assert judge(lake, catalog(check_id)) == ("pass", 0.0)


def test_s_jb_06_fails_on_a_day_twice_the_usual(lake: Lake) -> None:
    def mondays(today: int) -> Rows:
        rows: list[dict[str, Any]] = []
        for weeks, count in enumerate((today, 100, 104, 96, 100)):
            day = date(2025, 3, 10) - timedelta(days=7 * weeks)
            rows += [{"event_id": f"{day}-{n}", "event_date": day} for n in range(count)]
        return rows

    spec = catalog("S-JB-06")
    publish(lake, {BOARD: mondays(110)})
    assert judge(lake, spec)[0] == "pass"
    publish(lake, {BOARD: mondays(200)}, version="t2")
    status, z = judge(lake, spec)
    assert status == "fail" and z == pytest.approx(100 / (1.4826 * 10))
    assert not spec.blocking  # an alert, not a stop: volume swings for real reasons too


def test_s_hr_03_fails_on_an_employees_differing_copies(lake: Lake) -> None:
    spec = catalog("S-HR-03", "quarantine.hris")
    row = {"snapshot_date": date(2025, 3, 10), "employee_id": "E1", "_source_line": 7}
    publish(lake, {"quarantine.hris": [{**row, "reason_code": "MALFORMED_ROW"}]})
    assert judge(lake, spec) == ("pass", 0.0)  # other reasons are other checks' business
    publish(lake, {"quarantine.hris": [{**row, "reason_code": "CONFLICTING_DUPLICATE"}] * 2}, "t2")
    assert judge(lake, spec) == ("fail", 2.0)


def _version(employee: str, start: date, end: date, n: int = 1) -> dict[str, Any]:
    return {
        "employee_id": employee,
        "effective_from": start,
        "effective_to": end,
        "is_current": end == OPEN,
        "version_number": n,
    }


def test_g_emp_01_wants_one_current_version_each(lake: Lake) -> None:
    rows = [
        _version("E1", date(2025, 1, 1), OPEN),
        _version("E1", date(2025, 2, 1), OPEN, 2),  # two current versions
        _version("E2", date(2025, 1, 1), date(2025, 2, 1)),  # none
        _version("E3", date(2025, 1, 1), date(2025, 2, 1)),
        _version("E3", date(2025, 2, 1), OPEN, 2),
        {"employee_sk": -1, "employee_id": None, "is_current": True},  # the unknown member
    ]
    publish(lake, {EMPLOYEES: rows})
    assert judge(lake, catalog("G-EMP-01")) == ("fail", 2.0)
    publish(lake, {EMPLOYEES: rows[3:]}, version="t2")
    assert judge(lake, catalog("G-EMP-01")) == ("pass", 0.0)


def test_g_emp_02_wants_versions_end_to_end(lake: Lake) -> None:
    rows = [
        _version("E1", date(2025, 1, 1), date(2025, 2, 1)),
        _version("E1", date(2025, 2, 5), OPEN, 2),  # a gap
        _version("E2", date(2025, 1, 1), date(2025, 3, 1)),
        _version("E2", date(2025, 2, 1), OPEN, 2),  # an overlap
        _version("E3", date(2025, 1, 1), date(2025, 1, 1)),  # ends where it starts
        _version("E4", date(2025, 1, 1), date(2025, 2, 1)),
        _version("E4", date(2025, 2, 1), OPEN, 2),
    ]
    publish(lake, {EMPLOYEES: rows})
    assert judge(lake, catalog("G-EMP-02")) == ("fail", 3.0)
    publish(lake, {EMPLOYEES: rows[5:]}, version="t2")
    assert judge(lake, catalog("G-EMP-02")) == ("pass", 0.0)


STAGES = ("applied", "recruiter_screen", "phone_screen", "onsite", "offer")


def _application(app: str, stage: str, outcome: str, **changes: Any) -> dict[str, Any]:
    """An application at `stage`, every stage up to it reached a day apart from 2025-03-01."""
    reached = STAGES[: STAGES.index(stage) + 1]
    row: dict[str, Any] = {
        "application_id": app,
        "current_stage": stage,
        "outcome": outcome,
        "outcome_stage": None if outcome == "in_progress" else stage,
        **{f"{s}_date_key": 20250301 + n for n, s in enumerate(reached)},
    }
    if outcome in ("hired", "offer_declined", "no_start"):
        row["offer_decision_date_key"] = 20250310
    if outcome == "hired":
        row["start_date_key"] = 20250320
    return {**row, **changes}


GOOD_APPLICATIONS = [
    _application("a1", "applied", "in_progress"),
    _application("a2", "phone_screen", "rejected"),
    _application("a3", "offer", "in_progress"),  # an offer out, not decided yet
    _application("a4", "offer", "hired"),
    _application("a5", "offer", "offer_declined"),
    _application("a6", "offer", "no_start"),
    _application("a7", "onsite", "withdrawn"),
]


def test_g_app_02_wants_milestones_in_order(lake: Lake) -> None:
    bad = [
        _application("b1", "offer", "in_progress", offer_date_key=20250302),  # before onsite
        _application("b2", "offer", "hired", start_date_key=20250309),  # starts before deciding
    ]
    publish(lake, {PIPELINE: GOOD_APPLICATIONS + bad})
    assert judge(lake, catalog("G-APP-02")) == ("fail", 2.0)
    publish(lake, {PIPELINE: GOOD_APPLICATIONS}, version="t2")
    assert judge(lake, catalog("G-APP-02")) == ("pass", 0.0)


@pytest.mark.parametrize(
    "row",
    [
        _application("b1", "offer", "hired", start_date_key=None),
        _application("b2", "offer", "offer_declined", start_date_key=20250320),
        _application("b3", "offer", "no_start", offer_decision_date_key=None),
        _application("b4", "onsite", "rejected", offer_decision_date_key=20250310),
        _application("b5", "applied", "in_progress", outcome_stage="applied"),
        _application("b6", "phone_screen", "rejected", outcome_stage=None),
        _application("b7", "onsite", "withdrawn", outcome_stage="phone_screen"),
        _application("b8", "onsite", "in_progress", phone_screen_date_key=None),  # skipped
        _application("b9", "applied", "in_progress", onsite_date_key=20250305),  # ahead
        _application("b10", "applied", "unknown"),
    ],
    ids=lambda r: r["application_id"],
)
def test_g_app_03_wants_the_outcome_to_match_the_milestones(
    lake: Lake, row: dict[str, Any]
) -> None:
    publish(lake, {PIPELINE: GOOD_APPLICATIONS})
    assert judge(lake, catalog("G-APP-03")) == ("pass", 0.0)
    publish(lake, {PIPELINE: [*GOOD_APPLICATIONS, row]}, version="t2")
    assert judge(lake, catalog("G-APP-03")) == ("fail", 1.0)


def _interviews(n: int, **first: Any) -> Rows:
    rows = [
        {"interview_id": f"I{k}", "interviewer_employee_id": "E1", "interviewer_employee_sk": 7}
        for k in range(n)
    ]
    rows[0] = {**rows[0], **first}
    return rows


def test_g_int_02_refuses_feedback_before_the_end(lake: Lake) -> None:
    publish(lake, {INTERVIEWS: _interviews(3, feedback_latency_hours=0.0)})
    assert judge(lake, catalog("G-INT-02")) == ("pass", 0.0)
    publish(lake, {INTERVIEWS: _interviews(3, feedback_latency_hours=-0.5)}, version="t2")
    assert judge(lake, catalog("G-INT-02")) == ("fail", 1.0)


def test_g_int_03_fails_above_a_thousandth_unresolved(lake: Lake) -> None:
    publish(lake, {INTERVIEWS: _interviews(1000, interviewer_employee_sk=-1)})
    assert judge(lake, catalog("G-INT-03")) == ("pass", 0.001)  # at the line is still a pass
    publish(lake, {INTERVIEWS: _interviews(999, interviewer_employee_sk=-1)}, version="t2")
    status, rate = judge(lake, catalog("G-INT-03"))
    assert status == "fail" and rate == pytest.approx(1 / 999)
    assert not catalog("G-INT-03").blocking


def _events(sks: Sequence[int | None], bots: int = 0) -> Rows:
    return [
        {"event_id": f"e{n}", "requisition_sk": sk, "is_suspected_bot": n < bots}
        for n, sk in enumerate(sks)
    ]


def test_g_jb_01_counts_only_events_that_name_a_requisition(lake: Lake) -> None:
    publish(lake, {FACT: _events([-1, *([None] * 2000), *([5] * 999)])})
    status, rate = judge(lake, catalog("G-JB-01"))  # 1 of 1,000, not of 3,000
    assert status == "pass" and rate == pytest.approx(0.001)
    publish(lake, {FACT: _events([-1, -1, *([5] * 998)])}, version="t2")
    assert judge(lake, catalog("G-JB-01"))[0] == "fail"


def test_g_jb_02_warns_above_a_15_percent_bot_share(lake: Lake) -> None:
    publish(lake, {FACT: _events([None] * 20, bots=3)})
    assert judge(lake, catalog("G-JB-02")) == ("pass", 0.15)
    publish(lake, {FACT: _events([None] * 20, bots=4)}, version="t2")
    assert judge(lake, catalog("G-JB-02")) == ("warn", 0.2)


def test_every_check_is_tested_for_teeth() -> None:
    """A new check gets a case here: the tests above name every id in the catalog."""
    source = Path(__file__).read_text(encoding="utf-8")
    generic = {s.id for s in CATALOG if s.type in ("unique", "referential")}
    named = {n for n in re.findall(r'"([A-Z]+-[A-Z0-9-]+)"', source) if ID.fullmatch(n)}
    assert {s.id for s in CATALOG} - generic <= named


# --- the checks of a run (T2.11b) -------------------------------------------------------------


def _stream(lines: int, quarantined: int = 0, duplicates: int = 0) -> dict[str, Any]:
    held = {"MALFORMED_JSON": quarantined} if quarantined else {}
    written = lines - quarantined - duplicates
    return {
        "objects": 1,
        "lines": lines,
        "written": written,
        "duplicates": duplicates,
        "quarantined": held,
    }


@pytest.mark.parametrize(
    ("check_id", "source", "table"),
    [("S-SCH-02", "scheduling", SCHEDULING), ("S-JB-02", "jobboard", BOARD)],
)
def test_a_run_quarantining_over_1_percent_fails(
    lake: Lake, check_id: str, source: str, table: str
) -> None:
    publish(lake, {table: []})
    for run, quarantined in (("p1", 3), ("p2", 4), ("p3", 11)):
        run_record(lake, source, run, _stream(1000, quarantined=quarantined))
    run_record(lake, source, "p0", _stream(10, quarantined=10))  # another run's: not judged
    spec = catalog(check_id)
    assert judge(lake, spec, "p1") == ("pass", 0.003)  # at the warning line
    assert judge(lake, spec, "p2") == ("warn", 0.004)
    assert judge(lake, spec, "p3") == ("fail", 0.011) and spec.blocking
    assert judge(lake, spec, "p9") == ("pass", None)  # no run with the gate's id: nothing to judge


@pytest.mark.parametrize(
    ("lines", "quarantined", "status"),
    [
        (17, 1, "warn"),  # dev's quietest day: one stray line is 5.9%
        (165, 2, "warn"),  # a median day, two stray lines
        (165, 3, "fail"),  # three: the floor (ADR-0045)
        (100, 3, "fail"),
        (1000, 2, "pass"),  # a busy day: 0.2%
    ],
)
def test_s_sch_02_needs_3_quarantined_lines_to_fail(
    lake: Lake, lines: int, quarantined: int, status: str
) -> None:
    publish(lake, {SCHEDULING: []})
    run_record(lake, "scheduling", "q1", _stream(lines, quarantined=quarantined))
    found, observed = judge(lake, catalog("S-SCH-02"), "q1")
    assert found == status
    assert observed == pytest.approx(quarantined / lines)


def test_s_jb_07_alerts_on_a_run_full_of_copies(lake: Lake) -> None:
    publish(lake, {BOARD: []})
    for run, duplicates in (("p1", 30), ("p2", 31), ("p3", 51)):
        run_record(lake, "jobboard", run, _stream(1000, duplicates=duplicates))
    spec = catalog("S-JB-07")
    assert [judge(lake, spec, run)[0] for run in ("p1", "p2", "p3")] == ["pass", "warn", "fail"]
    assert not spec.blocking


def test_s_ats_04_fails_on_a_watermark_moving_back(lake: Lake) -> None:
    def at(day: int) -> datetime:
        return datetime(2025, 3, day, tzinfo=UTC)

    extract(
        lake, at(1), "full", {"applications": (5, at(1)), "application_stage_changes": (9, 100)}
    )
    extract(
        lake,
        at(2),
        "incremental",
        {"applications": (2, at(2)), "application_stage_changes": (3, 100)},
    )
    spec = catalog("S-ATS-04")
    assert judge(lake, spec) == ("pass", 0.0)  # an id may stay where it was
    extract(
        lake,
        at(3),
        "incremental",
        {"applications": (1, at(1)), "application_stage_changes": (1, 99)},
    )
    assert judge(lake, spec) == ("fail", 2.0)
    extract(lake, at(4), "full", {"applications": (4, at(1)), "application_stage_changes": (4, 50)})
    assert judge(lake, spec) == ("fail", 2.0)  # a new baseline starts over, but history stays


def test_s_fh_01_fails_while_an_undelivered_object_is_there(lake: Lake) -> None:
    spec = catalog("S-FH-01")
    assert judge(lake, spec) == ("pass", 0.0)
    lake.write_new_text("bronze/_firehose_errors/scheduling/processing-failed/x", "{}")
    assert judge(lake, spec) == ("fail", 1.0) and not spec.blocking


def _snapshot(day: date, employees: Sequence[str], status: str = "active") -> Rows:
    return [
        {"snapshot_date": day, "employee_id": e, "employment_status": status} for e in employees
    ]


def test_s_hr_01_warns_without_the_logical_dates_snapshot(lake: Lake) -> None:
    publish(lake, {"silver.hris_snapshots": _snapshot(date(2025, 3, 9), ["E1"])})
    assert judge(lake, catalog("S-HR-01")) == ("warn", 1.0)
    publish(lake, {"silver.hris_snapshots": _snapshot(date(2025, 3, 10), ["E1"])}, "t2")
    assert judge(lake, catalog("S-HR-01")) == ("pass", 0.0)


@pytest.mark.parametrize(
    ("today", "status"), [(95, "pass"), (92, "warn"), (89, "fail"), (111, "fail")]
)
def test_s_hr_02_compares_rows_with_the_snapshot_before(
    lake: Lake, today: int, status: str
) -> None:
    rows = [
        *_snapshot(date(2025, 3, 8), [f"E{n}" for n in range(100)]),  # 2025-03-09 is missing
        *_snapshot(date(2025, 3, 10), [f"E{n}" for n in range(today)]),
    ]
    publish(lake, {"silver.hris_snapshots": rows})
    got, gap = judge(lake, catalog("S-HR-02"))
    assert got == status and gap == pytest.approx(abs(today - 100) / 100)


def test_s_hr_02_needs_both_snapshots(lake: Lake) -> None:
    publish(lake, {"silver.hris_snapshots": _snapshot(date(2025, 3, 10), ["E1"])})
    assert judge(lake, catalog("S-HR-02")) == ("pass", None)  # the first snapshot
    publish(lake, {"silver.hris_snapshots": _snapshot(date(2025, 3, 9), ["E1"])}, "t2")
    assert judge(lake, catalog("S-HR-02")) == ("pass", None)  # none today: S-HR-01's warning


def test_s_hr_04_fails_when_active_employees_vanish(lake: Lake) -> None:
    before = [f"E{n}" for n in range(1000)]
    rows = [
        *_snapshot(date(2025, 3, 9), before),
        *_snapshot(date(2025, 3, 9), ["T1", "T2"], status="terminated"),  # may age out
        *_snapshot(date(2025, 3, 10), before[6:]),  # E0 to E5 are gone
    ]
    held = [
        {
            "snapshot_date": date(2025, 3, 10),
            "employee_id": "E0",
            "reason_code": "CONFLICTING_DUPLICATE",
        }
    ]
    publish(lake, {"silver.hris_snapshots": rows, "quarantine.hris": []})
    assert judge(lake, catalog("S-HR-04")) == ("fail", 0.006)
    publish(lake, {"silver.hris_snapshots": rows, "quarantine.hris": held}, "t2")
    assert judge(lake, catalog("S-HR-04")) == ("pass", 0.005)  # E0 is held, not missing
    no_today = [r for r in rows if r["snapshot_date"] != date(2025, 3, 10)]
    publish(lake, {"silver.hris_snapshots": no_today, "quarantine.hris": []}, "t3")
    assert judge(lake, catalog("S-HR-04")) == ("pass", 0.0)  # no snapshot today: S-HR-01's


def test_s_hr_05_warns_about_a_files_missing_or_unknown_columns(lake: Lake) -> None:
    publish(lake, {"silver.hris_snapshots": []})
    ok = {"missing": [], "unknown": [], "renamed": {"mgr_id": "manager_id"}}  # an alias is fine
    headers = {
        f"bronze/hris/snapshot_date=2025-03-{d}/employees_202503{d}.csv.gz": h
        for d, h in (
            ("08", ok),
            ("09", {**ok, "missing": ["team"]}),
            ("10", {**ok, "unknown": ["shoe_size"]}),
        )
    }
    counts = {
        "files": 3,
        "files_read": 3,
        "lines": 0,
        "written": 0,
        "collapsed": 0,
        "quarantined": {},
    }
    run_record(lake, "hris", "p1", counts, headers=headers)
    run_record(lake, "hris", "p0", counts, headers=headers)  # judged under its own id only
    assert judge(lake, catalog("S-HR-05")) == ("warn", 2.0)
    run_record(lake, "hris", "p2", counts, headers={next(iter(headers)): ok})
    assert judge(lake, catalog("S-HR-05"), "p2") == ("pass", 0.0)


def test_x_01_reconciles_a_stream_runs_record_with_its_rows(lake: Lake) -> None:
    events = [
        {"event_id": f"e{n}", "_run_id": run} for n, run in enumerate(("p1", "p1", "p1", "p0"))
    ]
    publish(lake, {BOARD: events, "quarantine.jobboard": [{"reason_code": "X", "_run_id": "p1"}]})
    run_record(lake, "jobboard", "p1", _stream(6, quarantined=1, duplicates=2))
    assert judge(lake, catalog("X-01")) == ("pass", 0.0)
    publish(
        lake, {BOARD: events[1:], "quarantine.jobboard": []}, "t2"
    )  # a row and the held one lost
    run_record(lake, "jobboard", "p1", _stream(6, quarantined=1, duplicates=2), version="t2")
    assert judge(lake, catalog("X-01")) == ("fail", 1.0)


def test_x_01_reconciles_an_ats_run_with_its_extracts(lake: Lake) -> None:
    rows = [{"candidate_id": c, "_run_id": "p1"} for c in ("c1", "c2")]
    publish(lake, {"silver.ats_candidates": rows})
    landed = extract(lake, datetime(2025, 3, 1, tzinfo=UTC), "full", {"candidates": (3, None)})
    counts = {"ats_candidates": {"read": 3, "written": 2, "superseded": 1}}
    run_record(lake, "ats", "p1", counts, extracts=[landed])
    assert judge(lake, catalog("X-01")) == ("pass", 0.0)
    # A rebuild stamps every row with its own run, into a new version.
    publish(lake, {"silver.ats_candidates": [{**r, "_run_id": "p2"} for r in rows]}, "t2")
    counts = {"ats_candidates": {"read": 4, "written": 2, "superseded": 2}}
    run_record(lake, "ats", "p2", counts, version="t2", extracts=[landed])
    assert judge(lake, catalog("X-01"), "p2") == ("fail", 1.0)  # read a row no extract landed


def test_x_01_fails_a_run_that_wrote_more_than_it_read(lake: Lake) -> None:
    publish(lake, {BOARD: [{"event_id": f"e{n}", "_run_id": "p1"} for n in range(3)]})
    counts = {"objects": 1, "lines": 2, "written": 3, "duplicates": -1, "quarantined": {}}
    run_record(lake, "jobboard", "p1", counts)
    assert judge(lake, catalog("X-01")) == ("fail", 1.0)  # written 3 + quarantined 0 > read 2


ATS_HIRES: dict[str, Rows] = {
    "silver.ats_applications": [
        {"application_id": a, "candidate_id": c, "status": s}
        for a, c, s in (
            ("a1", "c1", "hired"),
            ("a2", "c2", "hired"),
            ("a3", "c3", "hired"),  # internal
            ("a4", "c4", "no_start"),
            ("a5", "c5", "hired"),  # started 13 days ago
            ("a6", "c6", "hired"),  # a no-start 8 days in, which the ATS hasn't corrected yet
        )
    ],
    "silver.ats_candidates": [
        {"candidate_id": f"c{n}", "is_internal": n == 3} for n in range(1, 7)
    ],
    "silver.ats_offers": [
        {"offer_id": f"o{n}", "application_id": f"a{n}", "status": "accepted", "start_date": d}
        for n, d in (
            (1, date(2025, 2, 24)),
            (2, date(2025, 2, 24)),
            (3, date(2025, 2, 20)),
            (4, date(2025, 2, 20)),
            (5, date(2025, 2, 25)),
            (6, date(2025, 3, 2)),
        )
    ],
}


def test_x_02_warns_about_an_external_hire_the_hris_never_shows(lake: Lake) -> None:
    """X-02 judges a start 14 or more days back (ADR-0042): a2's, exactly 14, and not a5's or
    a6's, which a no-start's correction can still overturn."""
    hris: list[dict[str, Any]] = [
        {"snapshot_date": date(2025, 3, 10), "employee_id": "E1", "ats_candidate_id": "c1"}
    ]
    publish(lake, {**ATS_HIRES, "silver.hris_snapshots": hris})
    assert judge(lake, catalog("X-02")) == ("warn", 1.0)  # a2 started on 2025-02-24 and isn't there
    hris.append({"snapshot_date": date(2025, 2, 25), "employee_id": "E2", "ats_candidate_id": "c2"})
    publish(lake, {**ATS_HIRES, "silver.hris_snapshots": hris}, "t2")
    assert judge(lake, catalog("X-02")) == ("pass", 0.0)  # in any snapshot will do


@pytest.mark.parametrize("check_id", ["X-02", "X-03"])
def test_x_02_and_x_03_wait_out_the_slowest_no_start_correction(check_id: str) -> None:
    """Until the ATS records a no-start, up to the generator's longest delay after the start, the
    application reads `hired` and the HRIS rightly lacks the move. X-02 and X-03 must wait longer
    than that, at every preset (ADR-0042, ADR-0043). An internal move can also be exported late,
    so X-03 must wait at least as long as the longest late export too."""
    found = re.search(r"date_sub\(:logical_date, (\d+)\)", catalog(check_id).params["sql"])
    assert found is not None
    grace = int(found.group(1))
    for preset in ("tiny", "dev", "full"):
        config = load_config(REPO / "config" / "generator" / "base.yaml", preset)
        assert grace > max(config.ats.offer.no_start_correction_delay_days), preset
        if check_id == "X-03":
            assert grace >= max(config.chaos.hris.retro_effective_days), preset


def test_x_03_warns_about_an_internal_hire_without_its_transfer(lake: Lake) -> None:
    """X-03 judges a start 14 or more days back (ADR-0043): p2's, exactly 14, and not p5's, an
    internal no-start the ATS hasn't corrected yet, or p4's."""
    pipeline = [
        {"application_id": a, "is_internal": internal, "outcome": "hired", "start_date_key": key}
        for a, internal, key in (
            ("p1", True, 20250220),
            ("p2", True, 20250224),
            ("p3", False, 20250220),
            ("p4", True, 20250308),
            ("p5", True, 20250302),
        )
    ]
    moves: list[dict[str, Any]] = [
        {"employee_id": "E1", "application_id": "p1", "movement_type": "internal_transfer"},
        {"employee_id": "E2", "application_id": None, "movement_type": "promotion"},
    ]
    publish(lake, {PIPELINE: pipeline, "gold.fct_employee_movement": moves})
    assert judge(lake, catalog("X-03")) == ("warn", 1.0)  # p2; p4 and p5 too recent to judge
    moves.append(
        {"employee_id": "E2", "application_id": "p2", "movement_type": "internal_transfer"}
    )
    publish(lake, {PIPELINE: pipeline, "gold.fct_employee_movement": moves}, "t2")
    assert judge(lake, catalog("X-03")) == ("pass", 0.0)


def test_x_04_wants_the_warehouse_to_hold_every_gold_row(lake: Lake) -> None:
    from hirestream.transforms import gold

    publish(lake, {f"gold.{t}": [] for t in gold.TABLES})
    publish(lake, {"gold.dim_date": [{"date_key": 1}, {"date_key": 2}]}, "t2")

    def counts(**rows: int | None) -> dict[str, Any]:
        found = [(t, rows.get(t, 0)) for t in gold.TABLES if t not in rows or rows[t] != -1]
        frame = lake.spark.createDataFrame(found, tables.PROVIDED["warehouse.counts"])
        return {"warehouse.counts": frame}

    spec = catalog("X-04")
    assert judge(lake, spec, provided=counts(dim_date=2)) == ("pass", 0.0)
    assert judge(lake, spec, provided=counts(dim_date=1)) == ("fail", 1.0)
    assert judge(lake, spec, provided=counts(dim_date=-1)) == ("fail", 2.0)  # not in the warehouse
    assert judge(lake, spec, provided=counts(dim_date=None)) == ("fail", 2.0)  # counted nothing
    assert spec.blocking
