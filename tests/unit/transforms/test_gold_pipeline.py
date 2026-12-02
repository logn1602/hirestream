"""fct_application_pipeline through the gold runner (SPEC §10.4, §10.5, ADR-0027): hand-made ATS
extracts and scheduling events through silver, incremental runs that recompute only what silver
touched, and the merge's run stamps."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession

from hirestream.transforms import fct_application_pipeline as pipeline
from hirestream.transforms import fct_interview, gold, silver_ats, silver_hris, silver_scheduling
from hirestream.transforms.common import keys, stream_silver, versions
from hirestream.transforms.common.lake import Lake, LakePaths
from hirestream.transforms.common.lineage import RunContext
from hirestream.transforms.common.manifest import Mode
from tests.pii import TEST_KEY
from tests.unit.transforms.ats_bronze import candidate, land, requisition
from tests.unit.transforms.bronze import event_at, put_object
from tests.unit.transforms.hris_bronze import employee, put_snapshot

STARTED = datetime(2026, 1, 1, tzinfo=UTC)
TABLES = [pipeline.TABLE]


def t(month: int, day: int, hour: int = 9) -> datetime:
    return datetime(2025, month, day, hour)


def app(app_id: str, cand: str, channel: str, applied: datetime, stage: str, status: str,
        reason: str | None, updated: datetime) -> tuple[Any, ...]:  # fmt: skip
    return (app_id, cand, "r1", channel, applied, stage, status, reason, updated)


def change(n: int, app_id: str, stages: tuple[str | None, str], statuses: tuple[str | None, str],
           reason: str, at: datetime) -> tuple[Any, ...]:  # fmt: skip
    return (n, app_id, *stages, *statuses, reason, at, "system")


def advance(n: int, app_id: str, frm: str, to: str, at: datetime) -> tuple[Any, ...]:
    return change(n, app_id, (frm, to), ("active", "active"), "advanced", at)


FIRST = {
    "candidates": [
        candidate("c1", "ann@x.example", t(1, 2)),
        candidate("c2", "bo@x.example", t(1, 2), internal="E7"),
    ],
    "requisitions": [requisition("r1", t(1, 3))],
    "applications": [
        app("a1", "c1", "career_site", t(1, 10), "offer", "hired", "offer_accepted", t(1, 17)),
        app("a2", "c2", "internal", t(1, 11), "applied", "active", None, t(1, 11)),
        app("a3", "c1", "referral", t(1, 12), "applied", "rejected", "not_selected", t(1, 13)),
    ],
    "application_stage_changes": [
        change(1, "a1", (None, "applied"), (None, "active"), "submitted", t(1, 10)),
        advance(2, "a1", "applied", "recruiter_screen", t(1, 12)),
        advance(3, "a1", "recruiter_screen", "phone_screen", t(1, 13)),
        advance(4, "a1", "phone_screen", "onsite", t(1, 14)),
        advance(5, "a1", "onsite", "offer", t(1, 15)),
        change(6, "a1", ("offer", "offer"), ("active", "hired"), "offer_accepted", t(1, 17)),
        change(7, "a2", (None, "applied"), (None, "active"), "submitted", t(1, 11)),
        change(8, "a3", (None, "applied"), (None, "active"), "submitted", t(1, 12)),
        change(9, "a3", ("applied", "applied"), ("active", "rejected"), "not_selected", t(1, 13)),
    ],
    "offers": [("o1", "a1", t(1, 15), "accepted", t(1, 17), date(2025, 2, 3), t(1, 17))],
}
SECOND = {  # a2 advances; a1 doesn't start: the late correction (SPEC §6.6)
    "applications": [
        app("a1", "c1", "career_site", t(1, 10), "offer", "no_start", "no_start", t(2, 6)),
        app("a2", "c2", "internal", t(1, 11), "recruiter_screen", "active", None, t(1, 21)),
    ],
    "application_stage_changes": [
        advance(10, "a2", "applied", "recruiter_screen", t(1, 21)),
        change(11, "a1", ("offer", "offer"), ("hired", "no_start"), "no_start", t(2, 6)),
    ],
}


def everything(*extracts: dict[str, Any]) -> dict[str, list[tuple[Any, ...]]]:
    """What a full extract after `extracts` holds: each row's latest copy, by primary key."""
    tables: dict[str, dict[Any, tuple[Any, ...]]] = {}
    for rows in extracts:
        for table, items in rows.items():
            tables.setdefault(table, {}).update({r[0]: r for r in items})
    return {table: list(items.values()) for table, items in tables.items()}


def ats(lake: Lake, run_id: str, at: datetime, rows: dict[str, Any], mode: Mode) -> None:
    land(lake, at.replace(tzinfo=UTC), rows, mode="full" if mode == "bulk" else "incremental")
    silver_ats.run(
        lake, TEST_KEY, RunContext(run_id, STARTED), mode=mode, as_of=at.replace(tzinfo=UTC)
    )


def scheduling(lake: Lake, run_id: str, mode: Mode, as_of: datetime) -> None:
    source = silver_scheduling.stream_source(lake.spark)
    context = RunContext(run_id, STARTED)
    stream_silver.run(lake, source, context, mode=mode, as_of=as_of.replace(tzinfo=UTC), window=48)


def build(
    lake: Lake, run_id: str, *, mode: gold.GoldMode = "incremental", days: int = 0
) -> gold.GoldRun:
    context = RunContext(run_id, STARTED)
    return gold.run(lake, context, tables=TABLES, mode=mode, as_of=STARTED, reprocess_days=days)


@dataclass
class Story:
    runs: dict[str, gold.GoldRun]
    rows: dict[str, dict[str, dict[str, Any]]]  # run -> application -> row, read right after it
    interviews: dict[tuple[str, str], dict[str, Any]]  # fct_interview, after the last run


@pytest.fixture(scope="module")
def story(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> Story:
    lake = Lake(spark, LakePaths.from_root(tmp_path_factory.mktemp("pipeline")))
    runs: dict[str, gold.GoldRun] = {}
    seen: dict[str, dict[str, dict[str, Any]]] = {}

    def step(run_id: str, **kwargs: Any) -> None:
        runs[run_id] = build(lake, run_id, **kwargs)
        version = versions.Version(run_id).key(lake.paths.gold(pipeline.TABLE))
        rows = lake.read_parquet(version, pipeline.SCHEMA).collect()
        seen[run_id] = {r.application_id: r.asDict() for r in rows}

    ats(lake, "s1", t(1, 20, 6), FIRST, "bulk")
    scheduling(lake, "e1", "bulk", t(1, 20, 6))  # no interviews yet
    step("g1")  # the first build: every application
    ats(lake, "s2", t(2, 7, 6), SECOND, "incremental")
    step("g2")  # a1 and a2, which the second extract touched
    step("g3", mode="full")
    interview = {
        "payload__interview_id": "I1",
        "payload__application_id": "a2",
        "payload__req_id": "r1",
    }
    scheduled = event_at(
        t(2, 8, 10), "interview_scheduled", **interview, payload__interviewer_ids=["E1"]
    )
    put_object(lake, t(2, 8, 10), [scheduled])
    put_object(lake, t(2, 9, 15), [event_at(t(2, 9, 15), payload__interview_id="I1")])
    scheduling(lake, "e2", "incremental", t(2, 10, 0))
    step("g4")  # a2's interview
    step("g5")  # nothing new
    step("g6", days=1)  # the trailing day of each source: a1 (ATS, Feb 6) and a2 (events, Feb 9)
    ats(lake, "s3", t(2, 11, 6), everything(FIRST, SECOND), "bulk")  # a new baseline
    step("g7")
    put_snapshot(lake, date(2025, 2, 1), [employee(date(2025, 2, 1), "E1")])  # the interviewer
    silver_hris.run(lake, TEST_KEY, RunContext("h1", STARTED), mode="bulk", as_of=STARTED)
    tables = ["dim_employee", fct_interview.TABLE]
    context = RunContext("i1", STARTED)
    runs["i1"] = gold.run(lake, context, tables=tables, as_of=STARTED, reprocess_days=0)
    key = versions.Version("i1").key(lake.paths.gold(fct_interview.TABLE))
    interviews = {
        (r.interview_id, r.interviewer_employee_id): r.asDict()
        for r in lake.read_parquet(key, fct_interview.SCHEMA).collect()
    }
    return Story(runs, seen, interviews)


def notes(story: Story, run: str) -> dict[str, Any]:
    return dict(story.runs[run].tables[pipeline.TABLE].notes)


def stamps(story: Story, run: str) -> dict[str, str]:
    return {a: r["_updated_run_id"] for a, r in story.rows[run].items()}


def test_the_first_build_recomputes_every_application(story: Story) -> None:
    assert {k: notes(story, "g1")[k] for k in ("full", "recomputed", "updated")} == {
        "full": True,
        "recomputed": 3,
        "updated": 3,
    }
    assert notes(story, "g1")["runs"] == {"ats": ["s1"], "scheduling": ["e1"]}
    assert notes(story, "g1")["outcomes"] == {"in_progress": 1, "rejected": 1, "hired": 1}
    assert stamps(story, "g1") == dict.fromkeys(["a1", "a2", "a3"], "g1")
    assert story.runs["g1"].record["inputs"]["scheduling"] == {"version": "e1"}


def test_an_incremental_run_recomputes_what_the_extract_touched(story: Story) -> None:
    assert {k: notes(story, "g2")[k] for k in ("full", "recomputed", "updated")} == {
        "full": False,
        "recomputed": 2,
        "updated": 2,
    }
    assert stamps(story, "g2") == {"a1": "g2", "a2": "g2", "a3": "g1"}
    a1, a2 = story.rows["g2"]["a1"], story.rows["g2"]["a2"]
    assert (a1["outcome"], a1["start_date_key"], a1["offer_decision_date_key"]) == (
        "no_start",
        None,
        20250117,
    )
    assert (a2["current_stage"], a2["recruiter_screen_date_key"]) == ("recruiter_screen", 20250121)


def test_a_full_rebuild_after_it_changes_nothing(story: Story) -> None:
    assert story.rows["g3"] == story.rows["g2"]  # run stamps included: no row hash changed
    assert {k: notes(story, "g3")[k] for k in ("full", "recomputed", "updated")} == {
        "full": True,
        "recomputed": 3,
        "updated": 0,
    }


def test_new_interview_events_recompute_their_application(story: Story) -> None:
    assert {k: notes(story, "g4")[k] for k in ("recomputed", "updated")} == {
        "recomputed": 1,
        "updated": 1,
    }
    a2 = story.rows["g4"]["a2"]
    assert (a2["interview_count"], a2["feedback_pending_count"], a2["_updated_run_id"]) == (
        1,
        1,
        "g4",
    )
    assert stamps(story, "g4") == {"a1": "g2", "a2": "g4", "a3": "g1"}


def test_nothing_new_recomputes_nothing_and_the_window_reaches_back(story: Story) -> None:
    assert {k: notes(story, "g5")[k] for k in ("recomputed", "updated")} == {
        "recomputed": 0,
        "updated": 0,
    }
    assert story.rows["g5"] == story.rows["g4"]
    assert {k: notes(story, "g6")[k] for k in ("recomputed", "updated")} == {
        "recomputed": 2,
        "updated": 0,
    }


def test_a_new_baseline_recomputes_everything(story: Story) -> None:
    assert notes(story, "g7")["full"] is True
    assert notes(story, "g7")["updated"] == 0  # the same data, extracted again
    assert story.rows["g7"] == story.rows["g6"]


def test_the_pipeline_needs_scheduling_silver(spark: SparkSession, tmp_path: Path) -> None:
    lake = Lake(spark, LakePaths.from_root(tmp_path))
    ats(lake, "s1", t(1, 20, 6), FIRST, "bulk")
    with pytest.raises(gold.GoldInputError, match="run silver --source scheduling` first"):
        build(lake, "g1")


def test_a_second_row_for_an_application_is_never_published(spark: SparkSession) -> None:
    row: dict[str, Any] = dict.fromkeys(pipeline.SCHEMA.fieldNames())
    row |= {"application_id": "a1", "outcome": "hired", "row_hash": 0, "_updated_run_id": "g1"}
    row |= dict.fromkeys(("candidate_sk", "requisition_sk", "channel_key"), -1)
    row |= dict.fromkeys(("interview_count", "feedback_pending_count"), 0)
    twice = spark.createDataFrame([tuple(row.values())] * 2, pipeline.SCHEMA)
    with pytest.raises(gold.GoldKeyError, match="1 row\\(s\\) share an application_id"):
        gold.check_pipeline(twice)


def test_the_interview_fact_reads_the_same_silver(story: Story) -> None:
    assert list(story.interviews) == [("I1", "E1")]
    row = story.interviews[("I1", "E1")]
    assert (row["final_status"], row["application_id"], row["interviewer_weekly_load"]) == (
        "completed",
        "a2",
        1,
    )
    assert keys.UNKNOWN not in (
        row["interviewer_employee_sk"],
        row["requisition_sk"],
        row["candidate_sk"],
    )
    notes = story.runs["i1"].tables[fct_interview.TABLE].notes
    assert (notes["interviews"], notes["final_status"]) == (1, {"completed": 1})
