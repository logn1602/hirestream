"""fct_jobboard_event's bot rules and keys, and agg_jobboard_req_daily (SPEC §10.4, ADR-0029), on
hand-made job board silver rows: one visitor per rule, and the bots the rules can't see."""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Iterator
from datetime import date, datetime, timedelta
from itertools import count
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from hirestream.generator import jobboard
from hirestream.transforms import (
    agg_jobboard_req_daily,
    dim_employee,
    fct_jobboard_event,
    silver_jobboard,
)
from hirestream.transforms.common import keys
from hirestream.transforms.dim_employee import OPEN_END

DAY = date(2025, 3, 3)
BROWSER = "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_0) AppleWebKit/605.1.15 Safari/605.1.15"
GOOGLEBOT = "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)"
IDS = count(1)


def at(seconds: float, day: date = DAY) -> datetime:
    return datetime(day.year, day.month, day.day, 9) + timedelta(seconds=seconds)


def event(kind: str, visitor: str, session: str, ts: datetime, **fields: Any) -> dict[str, Any]:
    return {
        "event_id": f"e{next(IDS)}",
        "event_type": kind,
        "event_ts_utc": ts,
        "visitor_id": visitor,
        "session_id": session,
        "user_agent": BROWSER,
        **fields,
        "event_date": ts.date(),
    }


def crawl(visitor: str, session: str, views: int, gap: float, agent: str = BROWSER,
          day: date = DAY) -> Iterator[dict[str, Any]]:  # fmt: skip
    """A bot's crawl: each job's detail page, then its view, `gap` seconds apart."""
    for i in range(views):
        ts = at(i * gap, day)
        req = f"r{i % 2 + 1}"
        yield event(
            "page_view", visitor, session, ts, page_type="job_detail", req_id=req, user_agent=agent
        )
        yield event("job_view", visitor, session, ts, req_id=req, user_agent=agent)


ROWS = [
    # v1, a person: searches, views r1, saves it and applies.
    event("job_search", "v1", "s1", at(0), query_text="data engineer", results_count=12),
    event("page_view", "v1", "s1", at(25), page_type="search_results"),
    event("job_view", "v1", "s1", at(50), req_id="r1", position_in_results=2),
    event("job_save", "v1", "s1", at(75), req_id="r1"),
    event("apply_start", "v1", "s1", at(100), req_id="r1"),
    event("apply_submit", "v1", "s1", at(125), req_id="r1", application_id="a1", candidate_id="c1"),
    # v2, an employee: views r1, and r9, which silver doesn't have.
    event("job_view", "v2", "s2", at(0), req_id="r1", employee_id="E1"),
    event("job_view", "v2", "s2", at(30), req_id="r9", employee_id="E1"),
    *crawl("v3", "s3", 70, 3.0),  # 70 views in 3.5 minutes: rapid_views
    *crawl("v4", "s4", 10, 60.0, GOOGLEBOT),  # slow, but says what it is: bot_user_agent
    *crawl(
        "v5", "s5", 110, 20.0
    ),  # slow and spoofed, 110 views and nothing else: view_only_session
    *crawl("v6", "s6", 40, 3.0),  # spoofed and only 40 views: passes (ADR-0007)
    # v7, a person with 101 views and a search: never a bot.
    event("job_search", "v7", "s7", at(0), query_text="analyst", results_count=40),
    *(event("job_view", "v7", "s7", at(30 + 30 * i), req_id="r2") for i in range(101)),
    *crawl("v3", "s8", 5, 60.0, day=DAY + timedelta(days=1)),  # v3 the next day, at a human pace
]


def frame(spark: SparkSession, rows: list[dict[str, Any]]) -> DataFrame:
    schema = silver_jobboard.JOBBOARD_EVENTS_SCHEMA
    names = schema.fieldNames()
    return spark.createDataFrame(
        [tuple({**dict.fromkeys(names), **r}[n] for n in names) for r in rows], schema
    )


def versions(spark: SparkSession) -> DataFrame:
    names = dim_employee.SCHEMA.fieldNames()
    row = dict.fromkeys(names) | {
        "employee_id": "E1",
        "employee_sk": 77,
        "effective_from": date(2020, 1, 1),
        "effective_to": OPEN_END,
    }
    return spark.createDataFrame([tuple(row[n] for n in names)], dim_employee.SCHEMA)


@pytest.fixture(scope="module")
def built(spark: SparkSession) -> DataFrame:
    requisitions = spark.createDataFrame([("r1",), ("r2",)], "req_id string")
    rows = fct_jobboard_event.build(frame(spark, ROWS), versions(spark), requisitions)
    assert rows.schema.fieldNames() == fct_jobboard_event.SCHEMA.fieldNames()
    return spark.createDataFrame(rows.collect(), fct_jobboard_event.SCHEMA)


def by_visitor_day(built: DataFrame) -> dict[tuple[str, int], set[str | None]]:
    out: dict[tuple[str, int], set[str | None]] = {}
    for r in built.collect():
        out.setdefault((r.visitor_id, r.event_date_key), set()).add(r.bot_rule)
    return out


def test_each_rule_flags_a_whole_visitor_day(built: DataFrame) -> None:
    rules = by_visitor_day(built)
    assert rules == {
        ("v1", 20250303): {None},
        ("v2", 20250303): {None},
        ("v3", 20250303): {"rapid_views"},
        ("v4", 20250303): {"bot_user_agent"},
        ("v5", 20250303): {"view_only_session"},
        ("v6", 20250303): {None},  # the blind spot ADR-0007 designed: spoofed, 40 views
        ("v7", 20250303): {None},  # 101 views with a search: a person
        ("v3", 20250304): {None},  # bots are judged a day at a time
    }
    flagged = Counter(r.event_type for r in built.where(F.col("is_suspected_bot")).collect())
    assert flagged == {"page_view": 190, "job_view": 190}  # v3, v4, v5: their page views too


def test_keys_are_null_unknown_or_resolved(spark: SparkSession, built: DataFrame) -> None:
    rows = {r.event_id: r.asDict() for r in built.collect()}
    internal = [r for r in rows.values() if r["visitor_id"] == "v2"]
    assert {(r["employee_sk"], r["is_internal"]) for r in internal} == {(77, True)}
    assert {r["employee_sk"] for r in rows.values() if r["visitor_id"] == "v1"} == {None}
    r1 = spark.range(1).select(F.xxhash64(F.lit("r1"))).first()
    assert r1 is not None
    sks = {r["requisition_sk"] for r in internal}
    assert sks == {r1[0], keys.UNKNOWN}  # r1 resolves, r9 doesn't
    search = next(
        r for r in rows.values() if r["event_type"] == "job_search" and r["visitor_id"] == "v1"
    )
    assert search["requisition_sk"] is None  # no requisition at all


def test_the_daily_requisition_view_leaves_bots_out(spark: SparkSession, built: DataFrame) -> None:
    daily = {
        (r.requisition_sk, r.event_date_key): r.asDict()
        for r in agg_jobboard_req_daily.build(built).collect()
    }
    hashed = spark.range(1).select(F.xxhash64(F.lit("r1")), F.xxhash64(F.lit("r2"))).first()
    assert hashed is not None
    r1, r2 = hashed
    one = daily[(r1, 20250303)]
    # People: v1 and v2 viewed r1, and v6's 20 views of it pass as human. The bots v3, v4 and
    # v5 viewed it 35, 5 and 55 times.
    assert (one["views"], one["unique_visitors"], one["internal_views"]) == (22, 3, 1)
    assert (one["saves"], one["apply_starts"], one["apply_submits"]) == (1, 1, 1)
    assert one["bot_views_excluded"] == 95
    assert daily[(r2, 20250303)]["views"] == 101 + 20  # v7 and v6
    assert (keys.UNKNOWN, 20250303) in daily  # r9's views still count, against the unknown member


def test_known_bot_agents_match_and_browsers_dont() -> None:
    """Every agent the generator gives a known bot is caught by rule 2, and no browser is."""
    pattern = re.compile(fct_jobboard_event.BOT_AGENT)
    assert all(pattern.search(agent) for agent in jobboard.BOT_USER_AGENTS)
    browsers = [agent for agents in jobboard.USER_AGENTS.values() for agent in agents]
    assert browsers and not [agent for agent in browsers if pattern.search(agent)]
