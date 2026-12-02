"""fct_application_pipeline's rows, merge and touched applications (SPEC §10.4, ADR-0027), on
hand-made ATS silver rows and scheduling events: one application per outcome."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date, datetime
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from hirestream.transforms import fct_application_pipeline as pipeline
from hirestream.transforms import silver_scheduling
from hirestream.transforms.common import keys
from hirestream.transforms.dim_source_channel import CHANNELS

NAMES = [name for name, _ in CHANNELS]
APPS = (
    "application_id string, candidate_id string, req_id string, source_channel string, "
    "applied_at timestamp, current_stage string, status string, status_reason string, "
    "updated_at timestamp"
)
CHANGES = (
    "change_id long, application_id string, from_stage string, to_stage string, "
    "from_status string, to_status string, reason string, changed_at timestamp, changed_by string"
)
OFFERS = (
    "offer_id string, application_id string, extended_at timestamp, status string, "
    "decided_at timestamp, start_date date, updated_at timestamp"
)
CANDIDATES = "candidate_id string, is_internal boolean, employee_id string, updated_at timestamp"
REQUISITIONS = "req_id string, updated_at timestamp"
STAGES = pipeline.STAGES


def t(day: int, hour: int = 9) -> datetime:
    return datetime(2025, 1, day, hour)


def journey(
    app: str, applied: int, stages: int, end: tuple[str, str, int] | None
) -> list[tuple[Any, ...]]:
    """Stage changes: submitted, then advanced through `stages` more stages a day apart from
    `applied`... each advance on the day in `days`, then an optional (status, reason, day) end."""
    rows: list[tuple[Any, ...]] = [(None, "applied", None, "active", "submitted", t(applied))]
    for i in range(stages):
        day = ADVANCES[app][i]
        rows.append((STAGES[i], STAGES[i + 1], "active", "active", "advanced", t(day)))
    if end is not None:
        status, reason, day = end
        stage = STAGES[stages]
        before = "hired" if status == "no_start" else "active"
        rows.append((stage, stage, before, status, reason, t(day)))
    return [(app, *r) for r in rows]


ADVANCES = {
    "a1": [12, 15, 20, 25],
    "a2": [13],
    "a3": [14, 18, 22],
    "a4": [12, 15, 20, 25],
    "a5": [11, 12, 14, 16],
    "a6": [12, 15, 20, 26],
    "a7": [],
}
CHANGE_ROWS = [
    *journey("a1", 10, 4, ("hired", "offer_accepted", 27)),
    *journey("a2", 11, 1, ("rejected", "not_selected", 14)),
    *journey("a3", 12, 3, None),
    *journey("a4", 10, 4, ("offer_declined", "offer_declined", 28)),
    *journey("a5", 10, 4, ("hired", "offer_accepted", 20)),
    ("a5", "offer", "offer", "hired", "no_start", "no_start", datetime(2025, 2, 5, 9)),
    *journey("a6", 10, 4, ("rejected", "position_filled", 27)),
    *journey("a7", 10, 0, None),
]
APPLICATIONS = [
    ("a1", "c1", "r1", "career_site", t(10), "offer", "hired", "offer_accepted", t(27)),
    ("a2", "c2", "r1", "internal", t(11), "recruiter_screen", "rejected", "not_selected", t(14)),
    ("a3", "c1", "r2", "referral", t(12), "onsite", "active", None, t(22)),
    ("a4", "c3", "r1", "sourced", t(10), "offer", "offer_declined", "offer_declined", t(28)),
    ("a5", "c3", "r2", "agency", t(10), "offer", "no_start", "no_start", datetime(2025, 2, 5, 9)),
    ("a6", "c1", "r1", "career_site", t(10), "offer", "rejected", "position_filled", t(27)),
    ("a7", "c9", "r9", "billboard", t(10), "applied", "active", None, t(10)),
]
OFFER_ROWS = [
    ("o1", "a1", t(25), "accepted", t(27), date(2025, 2, 10), t(27)),
    ("o4", "a4", t(25), "declined", t(28), None, t(28)),
    ("o5", "a5", t(16), "accepted", t(20), date(2025, 2, 1), t(20)),
]
CANDIDATE_ROWS = [
    ("c1", False, None, t(1)),
    ("c2", True, "E7", t(1)),
    ("c3", False, None, t(1)),
]
REQUISITION_ROWS = [("r1", t(1)), ("r2", t(1))]
EVENTS = [  # (event_id, type, interview, ts, application, interviewer_ids, interviewer_id)
    ("v1", "interview_scheduled", "i1", t(13), "a1", ["E1"], None),
    ("v2", "interview_completed", "i1", t(15, 10), None, None, None),
    ("v3", "feedback_submitted", "i1", t(15, 14), None, None, "E1"),
    ("v4", "interview_scheduled", "i2", t(16), "a1", ["E2", "E3"], None),
    ("v5", "interview_completed", "i2", t(20, 10), None, None, None),
    ("v6", "feedback_submitted", "i2", t(20, 15), None, None, "E2"),  # E3 never submits
    ("v7", "interview_scheduled", "i3", t(16), "a1", ["E4"], None),
    ("v8", "interview_cancelled", "i3", t(28, 8), None, None, None),  # a1's newest event
    ("v9", "interview_completed", "i9", t(21), None, None, None),  # its scheduled event was lost
]


def events_frame(spark: SparkSession, rows: Iterable[tuple[Any, ...]]) -> DataFrame:
    schema = silver_scheduling.SCHEDULING_EVENTS_SCHEMA
    out = []
    for event_id, kind, interview, ts, app, ids, who in rows:
        row = dict.fromkeys(schema.fieldNames())
        row |= {
            "event_id": event_id,
            "event_type": kind,
            "interview_id": interview,
            "event_ts": ts,
            "application_id": app,
            "interviewer_ids": ids,
            "interviewer_id": who,
            "event_date": ts.date(),
        }
        out.append(tuple(row[n] for n in schema.fieldNames()))
    return spark.createDataFrame(out, schema)


class Inputs:
    def __init__(self, spark: SparkSession, **override: list[tuple[Any, ...]]) -> None:
        self.applications = spark.createDataFrame(override.get("apps", APPLICATIONS), APPS)
        self.changes = spark.createDataFrame(
            changes_with_ids(CHANGE_ROWS) if "changes" not in override else override["changes"],
            CHANGES,
        )
        self.offers = spark.createDataFrame(override.get("offers", OFFER_ROWS), OFFERS)
        self.candidates = spark.createDataFrame(CANDIDATE_ROWS, CANDIDATES)
        self.requisitions = spark.createDataFrame(REQUISITION_ROWS, REQUISITIONS)
        self.events = events_frame(spark, override.get("events", EVENTS))

    def build(self) -> DataFrame:
        return pipeline.build(
            self.applications,
            self.changes,
            self.offers,
            self.candidates,
            self.requisitions,
            self.events,
            NAMES,
        )


def changes_with_ids(rows: list[tuple[Any, ...]]) -> list[tuple[Any, ...]]:
    return [(i, *r, "system") for i, r in enumerate(rows, start=1)]


@pytest.fixture(scope="module")
def rows(spark: SparkSession) -> dict[str, dict[str, Any]]:
    built = pipeline.merge(Inputs(spark).build(), None, None, "g1")
    assert built.schema.fieldNames() == pipeline.SCHEMA.fieldNames()
    return {r.application_id: r.asDict() for r in built.collect()}


def key(day: date | datetime) -> int:
    return int(day.strftime("%Y%m%d"))


def hashed(spark: SparkSession, value: str) -> int:
    return int(spark.range(1).select(F.xxhash64(F.lit(value))).first()[0])  # type: ignore[index]


def test_a_hire_has_every_milestone_lag_and_interview(
    spark: SparkSession, rows: dict[str, dict[str, Any]]
) -> None:
    a1 = rows["a1"]
    assert [a1[f"{m}_date_key"] for m in pipeline.MILESTONES] == [
        key(t(10)),
        key(t(12)),
        key(t(15)),
        key(t(20)),
        key(t(25)),
        key(t(27)),
        key(date(2025, 2, 10)),
    ]
    assert (a1["outcome"], a1["outcome_stage"], a1["outcome_reason"]) == (
        "hired",
        "offer",
        "offer_accepted",
    )
    assert {name: a1[name] for name, _, _ in pipeline.LAGS} == {
        "days_applied_to_screen": 2.0,
        "days_screen_to_phone": 3.0,
        "days_phone_to_onsite": 5.0,
        "days_onsite_to_offer": 5.0,
        "days_applied_to_offer": 15.0,
        "days_offer_to_decision": 2.0,
        "days_applied_to_accept": 17.0,
    }
    # i1 and i2 completed (i3 was cancelled); E3 still owes i2's feedback.
    assert (a1["interview_count"], a1["feedback_pending_count"]) == (2, 1)
    assert a1["last_event_ts"] == t(28, 8)  # the cancellation, after the offer was accepted
    assert (a1["candidate_sk"], a1["requisition_sk"], a1["channel_key"]) == (
        hashed(spark, "c1"),
        hashed(spark, "r1"),
        hashed(spark, "career_site"),
    )
    assert a1["is_internal"] is False and a1["_updated_run_id"] == "g1"


def test_each_outcome_and_where_it_ended(rows: dict[str, dict[str, Any]]) -> None:
    ended = {a: (r["outcome"], r["outcome_stage"], r["outcome_reason"]) for a, r in rows.items()}
    assert ended == {
        "a1": ("hired", "offer", "offer_accepted"),
        "a2": ("rejected", "recruiter_screen", "not_selected"),
        "a3": ("in_progress", None, None),
        "a4": ("offer_declined", "offer", "offer_declined"),
        "a5": ("no_start", "offer", "no_start"),
        "a6": ("rejected", "offer", "position_filled"),
        "a7": ("in_progress", None, None),
    }
    assert rows["a2"]["is_internal"] is True
    a3 = rows["a3"]
    assert (a3["onsite_date_key"], a3["offer_date_key"], a3["days_onsite_to_offer"]) == (
        key(t(22)),
        None,
        None,
    )


def test_a_no_start_keeps_the_acceptance_but_loses_the_start(
    rows: dict[str, dict[str, Any]],
) -> None:
    a5 = rows["a5"]
    assert (a5["offer_decision_date_key"], a5["start_date_key"]) == (key(t(20)), None)
    assert a5["days_applied_to_accept"] == 10.0
    a4 = rows["a4"]
    assert (a4["offer_decision_date_key"], a4["days_applied_to_accept"], a4["start_date_key"]) == (
        key(t(28)),
        None,
        None,
    )


def test_an_offer_stage_without_an_offer_has_no_decision(rows: dict[str, dict[str, Any]]) -> None:
    a6 = rows["a6"]
    assert (a6["offer_date_key"], a6["offer_decision_date_key"]) == (key(t(26)), None)


def test_keys_that_dont_resolve_are_the_unknown_member(rows: dict[str, dict[str, Any]]) -> None:
    a7 = rows["a7"]
    assert (a7["candidate_sk"], a7["requisition_sk"], a7["channel_key"], a7["is_internal"]) == (
        keys.UNKNOWN,
        keys.UNKNOWN,
        keys.UNKNOWN,
        None,
    )
    assert (a7["interview_count"], a7["feedback_pending_count"]) == (0, 0)


def test_the_row_hash_follows_the_columns(
    spark: SparkSession, rows: dict[str, dict[str, Any]]
) -> None:
    again = pipeline.merge(Inputs(spark).build(), None, None, "g2").collect()
    assert {r.application_id: r.row_hash for r in again} == {
        a: r["row_hash"] for a, r in rows.items()
    }
    assert len({r["row_hash"] for r in rows.values()}) == len(rows)


def advanced(base: list[tuple[Any, ...]]) -> list[tuple[Any, ...]]:
    """a3 reaches the offer stage on day 29: one more stage change."""
    return [*base, ("a3", "onsite", "offer", "active", "active", "advanced", t(29))]


def test_a_merge_recomputes_only_the_touched_rows(spark: SparkSession) -> None:
    first = Inputs(spark).build()
    previous = spark.createDataFrame(
        pipeline.merge(first, None, None, "g1").collect(), pipeline.SCHEMA
    )
    later = Inputs(
        spark,
        changes=changes_with_ids(advanced(CHANGE_ROWS)),
        apps=[(*r[:5], "offer", *r[6:8], t(29)) if r[0] == "a3" else r for r in APPLICATIONS],
    )
    touched = spark.createDataFrame([("a3",), ("a1",)], "application_id string")
    recomputed = later.build().join(touched, pipeline.KEY, "left_semi")
    merged = {
        r.application_id: r.asDict()
        for r in pipeline.merge(recomputed, previous, touched, "g2").collect()
    }
    assert merged["a3"]["offer_date_key"] == key(t(29)) and merged["a3"]["_updated_run_id"] == "g2"
    assert merged["a1"]["_updated_run_id"] == "g1"  # recomputed, unchanged: keeps its run
    assert {
        a: r["_updated_run_id"] for a, r in merged.items() if a not in ("a1", "a3")
    } == dict.fromkeys(["a2", "a4", "a5", "a6", "a7"], "g1")
    full = pipeline.merge(later.build(), previous, None, "g2").collect()
    assert sorted((tuple(r) for r in full), key=repr) == sorted(
        (tuple(r[n] for n in pipeline.SCHEMA.fieldNames()) for r in merged.values()), key=repr
    )


def test_touched_applications_come_from_every_source(spark: SparkSession) -> None:
    inputs = Inputs(spark)

    def touched(ats: dict[str, list[date]], events: list[date]) -> set[str]:
        found = pipeline.touched_applications(
            inputs.applications,
            inputs.changes,
            inputs.offers,
            inputs.candidates,
            inputs.requisitions,
            inputs.events,
            ats,
            events,
        )
        return {r.application_id for r in found.collect()}

    assert touched({}, []) == set()
    assert touched({"applications": [t(14).date()]}, []) == {"a2"}
    assert touched({"application_stage_changes": [t(26).date()]}, []) == {"a6"}
    assert touched({"offers": [t(20).date()]}, []) == {"a5"}
    assert touched({"candidates": [t(1).date()]}, []) == {"a1", "a2", "a3", "a4", "a5", "a6"}
    assert touched({"requisitions": [t(1).date()]}, []) == {"a1", "a2", "a3", "a4", "a5", "a6"}
    assert touched({}, [t(20).date()]) == {"a1"}  # i2 completed then
    assert touched({}, [t(21).date()]) == set()  # i9's application is unknown
