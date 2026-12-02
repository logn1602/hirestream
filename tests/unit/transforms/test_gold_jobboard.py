"""fct_jobboard_event and agg_jobboard_req_daily through the gold runner (SPEC §10.5, ADR-0029):
a full build into a new version, then an incremental run that rewrites only the dates silver
touched, in the live version, and equals a full rebuild."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession

from hirestream.transforms import (
    agg_jobboard_req_daily,
    fct_jobboard_event,
    gold,
    silver_ats,
    silver_hris,
    silver_jobboard,
)
from hirestream.transforms.common import stream_silver, versions
from hirestream.transforms.common.lake import Lake, LakePaths
from hirestream.transforms.common.lineage import RunContext
from hirestream.transforms.common.manifest import Mode
from tests.pii import TEST_KEY
from tests.unit.transforms.ats_bronze import land, requisition
from tests.unit.transforms.bronze import put_object, view_at
from tests.unit.transforms.hris_bronze import employee, put_snapshot

STARTED = datetime(2026, 1, 1, tzinfo=UTC)
TABLES = ["dim_employee", fct_jobboard_event.TABLE, agg_jobboard_req_daily.TABLE]


def hour(day: int, at: int = 10) -> datetime:
    return datetime(2025, 3, day, at, tzinfo=UTC)


def views(
    day: int, n: int, visitor: str = "v-person", **context: Any
) -> list[dict[str, Any] | str]:
    """`n` job views of R1 by one visitor on 2025-03-`day`, a minute apart."""
    return [
        view_at(
            hour(day).replace(minute=i),
            payload__req_id="R1",
            context__visitor_id=visitor,
            context__session_id=f"s-{visitor}-{day}",
            **context,
        )
        for i in range(n)
    ]


def board(lake: Lake, run_id: str, mode: Mode, as_of: datetime) -> None:
    source = silver_jobboard.stream_source(lake.spark)
    stream_silver.run(lake, source, RunContext(run_id, STARTED), mode=mode, as_of=as_of, window=48)


@dataclass
class Story:
    runs: dict[str, gold.GoldRun]
    events: dict[str, list[tuple[Any, ...]]]  # run -> the fact's rows, read right after it
    daily: dict[str, list[tuple[Any, ...]]]
    files: dict[str, dict[int, set[str]]]  # run -> date key -> the partition's file names


@pytest.fixture(scope="module")
def story(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> Story:
    lake = Lake(spark, LakePaths.from_root(tmp_path_factory.mktemp("jobboard")))
    land(lake, hour(1, 0), {"requisitions": [requisition("R1", datetime(2025, 3, 1))]}, mode="full")
    silver_ats.run(lake, TEST_KEY, RunContext("s1", STARTED), mode="bulk", as_of=hour(1, 0))
    put_snapshot(lake, date(2025, 3, 1), [employee(date(2025, 3, 1), "E1")])
    silver_hris.run(lake, TEST_KEY, RunContext("h1", STARTED), mode="bulk", as_of=hour(1, 0))
    for day in (1, 2, 3):
        put_object(lake, hour(day), views(day, 3), source="jobboard")
    put_object(
        lake, hour(2, 11), views(2, 2, "v-staff", context__employee_id="E1"), source="jobboard"
    )
    board(lake, "b1", "bulk", hour(4, 0))
    runs: dict[str, gold.GoldRun] = {}
    events: dict[str, list[tuple[Any, ...]]] = {}
    daily: dict[str, list[tuple[Any, ...]]] = {}
    files: dict[str, dict[int, set[str]]] = {}

    def step(run_id: str, mode: gold.GoldMode = "incremental", days: int = 0) -> None:
        context = RunContext(run_id, STARTED)
        runs[run_id] = gold.run(
            lake, context, tables=TABLES, mode=mode, as_of=STARTED, reprocess_days=days
        )
        for table, out in ((fct_jobboard_event, events), (agg_jobboard_req_daily, daily)):
            live = versions.live(lake, gold.pointer(table.TABLE))
            assert live is not None
            df = lake.read_parquet(live.key(lake.paths.gold(table.TABLE)), table.SCHEMA)
            out[run_id] = sorted((tuple(r) for r in df.collect()), key=repr)
        live = versions.live(lake, gold.pointer(fct_jobboard_event.TABLE))
        assert live is not None
        root = live.key(lake.paths.gold(fct_jobboard_event.TABLE))
        files[run_id] = {
            int(name.split("=")[1]): set(lake.children(f"{root}/{name}"))
            for name in lake.children(root)
            if name.startswith(fct_jobboard_event.PARTITION)
        }

    step("g1")  # the first build: every date, into a new version
    put_object(lake, hour(3, 15), views(3, 2, "v-late"), source="jobboard")  # day 3 grows
    put_object(lake, hour(4, 9), views(4, 4), source="jobboard")  # and day 4 arrives
    board(lake, "b2", "incremental", hour(5, 0))
    step("g2")
    step("g3", mode="full")
    step("g4", days=1)  # nothing new from silver: the trailing day alone
    board(lake, "b3", "bulk", hour(5, 0))  # silver rebuilt: a new version of it
    step("g5")
    return Story(runs, events, daily, files)


def notes(story: Story, run: str) -> dict[str, Any]:
    return dict(story.runs[run].tables[fct_jobboard_event.TABLE].notes)


def test_the_first_build_writes_every_date_into_a_new_version(story: Story) -> None:
    first = story.runs["g1"].tables[fct_jobboard_event.TABLE]
    assert (first.version, first.published, first.rows) == ("g1", True, 11)
    assert (notes(story, "g1")["full"], notes(story, "g1")["runs"]) == (True, {"jobboard": ["b1"]})
    assert sorted(story.files["g1"]) == [20250301, 20250302, 20250303]
    assert notes(story, "g1")["unresolved_employees"] == 0  # E1 resolved, point-in-time


def test_an_incremental_run_rewrites_only_the_touched_dates_in_place(story: Story) -> None:
    second = story.runs["g2"].tables[fct_jobboard_event.TABLE]
    assert (second.version, second.published, second.rows) == ("g1", False, 17)
    assert (notes(story, "g2")["full"], notes(story, "g2")["dates_rewritten"]) == (False, 2)
    before, after = story.files["g1"], story.files["g2"]
    assert sorted(after) == [20250301, 20250302, 20250303, 20250304]
    assert after[20250301] == before[20250301] and after[20250302] == before[20250302]
    assert after[20250303] != before[20250303]  # rewritten with day 3's late views


def test_a_full_rebuild_equals_the_incremental_tables(story: Story) -> None:
    assert story.runs["g3"].tables[fct_jobboard_event.TABLE].version == "g3"
    assert story.events["g3"] == story.events["g2"]
    assert story.daily["g3"] == story.daily["g2"]


def test_the_daily_view_counts_each_day(story: Story) -> None:
    by_day = {row[1]: row for row in story.daily["g2"]}
    names = agg_jobboard_req_daily.SCHEMA.fieldNames()
    day2 = dict(zip(names, by_day[20250302], strict=True))
    assert (day2["views"], day2["unique_visitors"], day2["internal_views"]) == (5, 2, 2)
    day3 = dict(zip(names, by_day[20250303], strict=True))
    assert (day3["views"], day3["unique_visitors"]) == (5, 2)


def test_the_trailing_window_rewrites_the_newest_date(story: Story) -> None:
    fourth = story.runs["g4"].tables[fct_jobboard_event.TABLE]
    assert (fourth.version, fourth.published) == ("g3", False)
    assert notes(story, "g4")["dates_rewritten"] == 1  # 2025-03-04, silver's newest
    assert story.events["g4"] == story.events["g3"]


def test_a_new_silver_version_builds_a_new_version(story: Story) -> None:
    fifth = story.runs["g5"].tables[fct_jobboard_event.TABLE]
    assert (fifth.version, fifth.published, notes(story, "g5")["full"]) == ("g5", True, True)
    assert notes(story, "g5")["silver_version"] == "b3"
    assert story.events["g5"] == story.events["g4"]


def test_each_table_needs_its_inputs(spark: SparkSession, tmp_path: Path) -> None:
    lake = Lake(spark, LakePaths.from_root(tmp_path))
    put_snapshot(lake, date(2025, 3, 1), [employee(date(2025, 3, 1), "E1")])
    silver_hris.run(lake, TEST_KEY, RunContext("h1", STARTED), mode="bulk", as_of=hour(1, 0))

    def build(run_id: str, table: str) -> None:
        context = RunContext(run_id, STARTED)
        gold.run(lake, context, tables=[table], as_of=STARTED, reprocess_days=0)

    build("d1", "dim_employee")
    with pytest.raises(gold.GoldInputError, match="no jobboard silver yet"):
        build("x1", fct_jobboard_event.TABLE)
    with pytest.raises(gold.GoldInputError, match="no fct_jobboard_event yet"):
        build("x2", agg_jobboard_req_daily.TABLE)
