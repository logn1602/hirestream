"""fct_interview's rows (SPEC §10.4, ADR-0028) on hand-made scheduling events: one interview per
rule, a panel, and an interviewer whose dim_employee version changes mid-week."""

from __future__ import annotations

from datetime import date, datetime
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from hirestream.transforms import dim_employee, fct_interview, gold
from hirestream.transforms.common import keys
from hirestream.transforms.dim_employee import OPEN_END
from tests.unit.transforms.scheduling_events import event, events_frame

SOFT_CAP = 1  # E1 has two interviews in the week of 2025-01-13: overloaded


def t(day: int, hour: int = 10, month: int = 1) -> datetime:
    return datetime(2025, month, day, hour)


def scheduled(
    eid: str, iv: str, ts: datetime, start: datetime, who: list[str], **more: Any
) -> dict[str, Any]:
    fields: dict[str, Any] = {
        "application_id": "a1",
        "req_id": "r1",
        "interview_type": "phone_screen",
    }
    fields |= {"interviewer_ids": who, "scheduled_start_utc": start, "start_tz_inferred": False}
    return event(eid, "interview_scheduled", iv, ts, **(fields | more))


EVENTS = [
    # i1: done, feedback after 12 h, then updated.
    scheduled("e1", "i1", t(10), t(14), ["E1"]),
    event("e2", "interview_completed", "i1", t(14, 11), actual_end_utc=t(14, 11)),
    event("e3", "feedback_submitted", "i1", t(14, 23), interviewer_id="E1", recommendation="hire"),
    event("e4", "feedback_updated", "i1", t(16), interviewer_id="E1", recommendation="strong_hire"),
    # i2: a panel; E2 submits after exactly 48 h, E3 never does.
    scheduled(
        "e5",
        "i2",
        t(10),
        t(15),
        ["E2", "E3"],
        interview_type="onsite",
        loop_id="L1",
        session_index=1,
        interview_format="in_person",
    ),
    event("e6", "interview_completed", "i2", t(15, 11), actual_end_utc=t(15, 11)),
    event(
        "e7", "feedback_submitted", "i2", t(17, 11), interviewer_id="E2", recommendation="no_hire"
    ),
    # i3: moved twice, the second time with an inferred zone, then done; its req is unknown.
    scheduled("e8", "i3", t(10), t(14), ["E2"], req_id="r9"),
    event("e9", "interview_rescheduled", "i3", t(12), new_start_utc=t(21), start_tz_inferred=False),
    event("e10", "interview_rescheduled", "i3", t(20), new_start_utc=t(22), start_tz_inferred=True),
    event("e11", "interview_completed", "i3", t(22, 11), actual_end_utc=t(22, 11)),
    # i4: the candidate didn't show, and it was moved: scheduled again. Its application is unknown.
    scheduled("e12", "i4", t(10), t(16), ["E2"], application_id="a9"),
    event("e13", "interview_no_show", "i4", t(16, 11), no_show_party="candidate"),
    event(
        "e14", "interview_rescheduled", "i4", t(17), new_start_utc=t(23), start_tz_inferred=False
    ),
    # i5: cancelled, in E1's week: it doesn't count toward the load.
    scheduled("e15", "i5", t(10), t(15), ["E1"]),
    event("e16", "interview_cancelled", "i5", t(13)),
    # i6: the interviewer didn't show; E1's second interview that week, after a new version.
    scheduled("e17", "i6", t(10), t(16), ["E1"]),
    event("e18", "interview_no_show", "i6", t(16, 11), no_show_party="interviewer"),
    # i7: done recently, without feedback: not missing yet.
    scheduled("e19", "i7", t(20), t(30), ["E2"]),
    event("e20", "interview_completed", "i7", t(30, 11), actual_end_utc=t(30, 11)),
    # i9: its scheduled event was lost: no rows.
    event("e21", "interview_completed", "i9", t(14, 11), actual_end_utc=t(14, 11)),
    event(
        "e22", "interview_completed", "i9", t(2, 9, month=2), actual_end_utc=t(2, 9, month=2)
    ),  # the newest event
]


def versions(spark: SparkSession) -> DataFrame:
    """E1 changes version on 2025-01-15; E2 has one; E3 has none."""
    names = dim_employee.SCHEMA.fieldNames()
    rows = [
        ("E1", 101, date(2020, 1, 1), date(2025, 1, 15)),
        ("E1", 102, date(2025, 1, 15), OPEN_END),
        ("E2", 201, date(2020, 1, 1), OPEN_END),
    ]
    out = []
    for emp, sk, start, end in rows:
        row = dict.fromkeys(names) | {"employee_id": emp, "employee_sk": sk}
        out.append(tuple((row | {"effective_from": start, "effective_to": end})[n] for n in names))
    return spark.createDataFrame(out, dim_employee.SCHEMA)


@pytest.fixture(scope="module")
def rows(spark: SparkSession) -> dict[tuple[str, str], dict[str, Any]]:
    built = fct_interview.build(
        events_frame(spark, EVENTS),
        versions(spark),
        spark.createDataFrame([("a1", "c1")], "application_id string, candidate_id string"),
        spark.createDataFrame([("c1",)], "candidate_id string"),
        spark.createDataFrame([("r1",)], "req_id string"),
        SOFT_CAP,
    )
    assert built.schema.fieldNames() == fct_interview.SCHEMA.fieldNames()
    out = {(r.interview_id, r.interviewer_employee_id): r.asDict() for r in built.collect()}
    assert len(out) == built.count()  # G-INT-01: one row per (interview, interviewer)
    return out


def test_a_panel_gives_a_row_per_interviewer_and_lost_interviews_none(
    rows: dict[tuple[str, str], dict[str, Any]],
) -> None:
    assert sorted(rows) == [
        ("i1", "E1"),
        ("i2", "E2"),
        ("i2", "E3"),
        ("i3", "E2"),
        ("i4", "E2"),
        ("i5", "E1"),
        ("i6", "E1"),
        ("i7", "E2"),
    ]


def test_the_final_status_follows_the_newest_lifecycle_event(
    rows: dict[tuple[str, str], dict[str, Any]],
) -> None:
    status = {iv: r["final_status"] for (iv, _), r in rows.items()}
    assert status == {
        "i1": "completed",
        "i2": "completed",
        "i3": "completed",
        "i4": "scheduled",  # moved after the no-show
        "i5": "cancelled",
        "i6": "no_show_interviewer",
        "i7": "completed",
    }


def test_starts_and_reschedules(rows: dict[tuple[str, str], dict[str, Any]]) -> None:
    i3 = rows[("i3", "E2")]
    assert (i3["original_scheduled_start_utc"], i3["scheduled_start_utc"]) == (t(14), t(22))
    assert (i3["reschedule_count"], i3["start_tz_inferred"], i3["scheduled_date_key"]) == (
        2,
        True,
        20250122,
    )
    i4 = rows[("i4", "E2")]
    assert (i4["scheduled_start_utc"], i4["reschedule_count"], i4["completed_at_utc"]) == (
        t(23),
        1,
        None,
    )
    assert rows[("i1", "E1")]["start_tz_inferred"] is False


def test_feedback_latency_flags_and_recommendations(
    rows: dict[tuple[str, str], dict[str, Any]],
) -> None:
    def feedback(key: tuple[str, str]) -> tuple[Any, ...]:
        r = rows[key]
        return (
            r["feedback_latency_hours"],
            r["feedback_within_24h"],
            r["feedback_within_48h"],
            r["feedback_missing"],
            r["recommendation"],
            r["recommendation_updated"],
        )

    assert feedback(("i1", "E1")) == (12.0, True, True, False, "strong_hire", True)
    assert feedback(("i2", "E2")) == (48.0, False, True, False, "no_hire", False)
    assert feedback(("i2", "E3")) == (None, False, False, True, None, False)  # 18 days without
    assert feedback(("i7", "E2")) == (None, False, False, False, None, False)  # 3 days: not yet
    assert feedback(("i5", "E1"))[:4] == (None, None, None, None)  # not completed: not applicable


def test_weekly_load_leaves_out_cancelled_interviews(
    rows: dict[tuple[str, str], dict[str, Any]],
) -> None:
    load = {key: (r["interviewer_weekly_load"], r["is_overloaded"]) for key, r in rows.items()}
    # E1, week of 2025-01-13: i1 and i6 count, i5 (cancelled) doesn't.
    assert load[("i1", "E1")] == load[("i6", "E1")] == load[("i5", "E1")] == (2, True)
    # E2: i2 that week (i4 moved to the next one, with i3); E3 has only i2.
    assert load[("i2", "E2")] == (1, False) and load[("i2", "E3")] == (1, False)
    assert load[("i3", "E2")] == load[("i4", "E2")] == (2, True)


def test_keys_resolve_point_in_time_or_to_the_unknown_member(
    spark: SparkSession, rows: dict[tuple[str, str], dict[str, Any]]
) -> None:
    sk = {key: r["interviewer_employee_sk"] for key, r in rows.items()}
    assert (sk[("i1", "E1")], sk[("i6", "E1")]) == (101, 102)  # the version on each day
    assert sk[("i2", "E3")] == keys.UNKNOWN  # no version at all
    hashed = (
        spark.range(1)
        .select(F.xxhash64(F.lit("r1")).alias("r"), F.xxhash64(F.lit("c1")).alias("c"))
        .first()
    )
    assert hashed is not None
    i1 = rows[("i1", "E1")]
    assert (i1["requisition_sk"], i1["candidate_sk"]) == (hashed["r"], hashed["c"])
    assert rows[("i3", "E2")]["requisition_sk"] == keys.UNKNOWN  # r9 isn't in silver
    assert rows[("i4", "E2")]["candidate_sk"] == keys.UNKNOWN  # a9's candidate is unknown


def test_the_check_refuses_shared_rows_and_feedback_before_the_end(spark: SparkSession) -> None:
    row: dict[str, Any] = dict.fromkeys(fct_interview.SCHEMA.fieldNames())
    row |= {"interview_id": "i1", "interviewer_employee_id": "E1", "final_status": "completed"}
    row |= {"interviewer_employee_sk": 1, "requisition_sk": 2, "candidate_sk": 3}
    row |= {"reschedule_count": 0, "recommendation_updated": False}
    row |= {"interviewer_weekly_load": 1, "is_overloaded": False, "feedback_latency_hours": 2.0}

    def frame(*rows: dict[str, Any]) -> DataFrame:
        return spark.createDataFrame([tuple(r.values()) for r in rows], fct_interview.SCHEMA)

    with pytest.raises(gold.GoldKeyError, match="1 row\\(s\\) share an \\(interview_id"):
        gold.check_interviews(frame(row, row))
    with pytest.raises(gold.GoldCheckError, match="1 row\\(s\\) have feedback before the end"):
        gold.check_interviews(frame(row | {"feedback_latency_hours": -1.0}))
    assert gold.check_interviews(frame(row))["final_status"] == {"completed": 1}
