"""dim_employee and fct_employee_movement through the gold runner (SPEC §10.3 to §10.5,
ADR-0026): HRIS silver from hand-made snapshots, incremental builds that start from silver's
touched dates, and what the run record keeps."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from hirestream.transforms import dim_employee, fct_employee_movement, gold, silver_ats, silver_hris
from hirestream.transforms.common import versions
from hirestream.transforms.common.lake import Lake, LakePaths
from hirestream.transforms.common.lineage import RunContext
from tests.pii import TEST_KEY
from tests.unit.transforms.ats_bronze import application, candidate, land
from tests.unit.transforms.hris_bronze import Row, employee, put_snapshot

D0 = date(2025, 1, 1)
STARTED = datetime(2026, 1, 1, tzinfo=UTC)
AS_OF = datetime(2025, 1, 20, tzinfo=UTC)
EXTRACTED = datetime(2025, 1, 20, tzinfo=UTC)
WINDOW = {"sim_start": "2025-01-01", "sim_end": "2025-01-31"}
TABLES = [dim_employee.TABLE, fct_employee_movement.TABLE]


def day(n: int) -> date:
    return D0 + timedelta(days=n)


def roster(n: int) -> list[Row]:
    """Day n's snapshot."""
    d = day(n)
    moved = {"team": "Data", "job_effective_date": day(4).isoformat()} if n >= 4 else {}
    promoted = {"job_level": "L5", "job_effective_date": day(6).isoformat()} if n >= 8 else {}
    rows: list[Row] = [
        employee(d, "E1"),
        employee(d, "E2", **moved),  # an internal transfer on day 4 (the ATS hire below)
        employee(d, "E4", **promoted),  # a promotion effective day 6, exported late on day 8
        employee(  # terminated on the first day: an inferred version first (ADR-0026)
            d,
            "E5",
            hire_date="2024-06-22",
            employment_status="terminated",
            termination_date=D0.isoformat(),
            job_effective_date=D0.isoformat(),
        ),
    ]
    if n >= 2:  # hired on day 2
        rows.append(
            employee(d, "E3", hire_date=day(2).isoformat(), job_effective_date=day(2).isoformat())
        )
    return rows


def hris(lake: Lake, run_id: str, mode: str = "incremental") -> None:
    silver_hris.run(lake, TEST_KEY, RunContext(run_id, STARTED), mode=mode, as_of=AS_OF)  # type: ignore[arg-type]


def build(lake: Lake, run_id: str, *, mode: str = "incremental", days: int = 0) -> gold.GoldRun:
    context = RunContext(run_id, STARTED)
    return gold.run(lake, context, tables=TABLES, mode=mode, as_of=AS_OF, reprocess_days=days)  # type: ignore[arg-type]


def rows(lake: Lake, table: str, version: str) -> list[tuple[Any, ...]]:
    schema = gold.TABLES[table].schema
    df = lake.read_parquet(versions.Version(version).key(lake.paths.gold(table)), schema)
    return sorted((tuple(r) for r in df.collect()), key=repr)


@dataclass
class Story:
    lake: Lake
    runs: dict[str, gold.GoldRun]
    # Each run's rows, read right after it: a later publish prunes all but two versions.
    tables: dict[str, dict[str, list[tuple[Any, ...]]]]


@pytest.fixture(scope="module")
def story(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> Story:
    """One lake through a sequence of silver and gold runs."""
    lake = Lake(spark, LakePaths.from_root(tmp_path_factory.mktemp("employees")))
    offer = (
        "o2",
        "a2",
        datetime(2025, 1, 2),
        "accepted",
        datetime(2025, 1, 3),
        day(4),
        datetime(2025, 1, 3),
    )
    ats = {
        "candidates": [candidate("c2", "bo@x.example", datetime(2025, 1, 2), internal="E2")],
        "applications": [application("a2", "c2", datetime(2025, 1, 3), status="hired")],
        "offers": [offer],
    }
    land(lake, EXTRACTED, ats, mode="full")
    silver_ats.run(lake, TEST_KEY, RunContext("s1", STARTED), mode="bulk", as_of=AS_OF)
    lake.write_new_json("_runs/backfill/manifest.json", {"window": WINDOW})
    runs: dict[str, gold.GoldRun] = {}
    seen: dict[str, dict[str, list[tuple[Any, ...]]]] = {}

    def step(run_id: str, **kwargs: Any) -> None:
        runs[run_id] = build(lake, run_id, **kwargs)
        seen[run_id] = {t: rows(lake, t, run_id) for t in TABLES}

    for n in range(6):
        put_snapshot(lake, day(n), roster(n))
    hris(lake, "h1", mode="bulk")
    step("g1")  # the first build: full
    for n in range(6, 10):
        put_snapshot(lake, day(n), roster(n))
    hris(lake, "h2")  # days 6 to 9
    step("g2")
    step("g3", mode="full")
    fixed = [employee(day(3), "E1", location_city="Lima", job_effective_date=day(3).isoformat())]
    put_snapshot(lake, day(3), [*fixed, *roster(3)[1:]], revision=2)  # day 3, corrected
    hris(lake, "h3")
    step("g4")
    step("g5", mode="full")
    step("g6", days=3)  # nothing new: the trailing window alone
    step("g7")  # nothing new, no window: nothing to fold
    without_role_starts(lake, "g7")  # as a version written before T2.16 would be
    step("g8")
    return Story(lake, runs, seen)


def without_role_starts(lake: Lake, version: str) -> None:
    """Rewrite a dim_employee version without `role_start_date`."""
    key = versions.Version(version).key(lake.paths.gold(dim_employee.TABLE))
    old = StructType([f for f in dim_employee.SCHEMA.fields if f.name != dim_employee.ROLE_START])
    kept = lake.read_parquet(key, dim_employee.SCHEMA).drop(dim_employee.ROLE_START).collect()
    lake.spark.createDataFrame(kept, old).write.mode("overwrite").parquet(lake.paths.uri(key))


def since(story: Story, run: str) -> str | None:
    value = story.runs[run].tables[dim_employee.TABLE].notes["since"]
    assert value is None or isinstance(value, str)
    return value


def test_the_first_build_is_full_and_says_what_it_read(story: Story) -> None:
    first = story.runs["g1"]
    assert since(story, "g1") is None
    assert first.record["inputs"]["hris"] == {"version": "h1", "runs": ["h1"]}
    assert first.tables[dim_employee.TABLE].notes["clamped_effective_dates"] == 0
    # The unknown member; E1, E3, E4 once; E2 before and after its transfer; E5 inferred, then
    # reported.
    assert first.tables[dim_employee.TABLE].rows == 1 + 3 + 2 + 2
    movements = first.tables[fct_employee_movement.TABLE].notes
    assert movements["movement_types"] == {"termination": 1, "new_hire": 1, "internal_transfer": 1}
    assert movements["dim_employee"] == "g1"


def test_an_incremental_build_starts_at_silver_s_first_new_date(story: Story) -> None:
    assert since(story, "g2") == day(6).isoformat()  # h2 rebuilt days 6 to 9
    assert story.runs["g2"].record["inputs"]["hris"]["runs"] == ["h1", "h2"]
    assert since(story, "g4") == day(3).isoformat()  # h3 replaced day 3's file


@pytest.mark.parametrize(("incremental", "full"), [("g2", "g3"), ("g4", "g5")])
@pytest.mark.parametrize("table", TABLES)
def test_incremental_and_full_builds_agree(
    story: Story, incremental: str, full: str, table: str
) -> None:
    got, want = story.tables[incremental][table], story.tables[full][table]
    assert got and got == want


def test_a_late_export_and_a_correction_land_on_their_true_dates(story: Story) -> None:
    by_emp: dict[str, list[tuple[date, str | None, str | None]]] = {}
    names = dim_employee.SCHEMA.fieldNames()
    for values in story.tables["g4"][dim_employee.TABLE]:
        r = dict(zip(names, values, strict=True))
        if r["employee_id"]:
            by_emp.setdefault(r["employee_id"], []).append(
                (r["effective_from"], r["job_level"], r["location_city"])
            )
    assert sorted(by_emp["E4"])[-1][:2] == (day(6), "L5")  # seen on day 8, effective day 6
    # Only day 3's file changed, so E1 is in Lima for that day, then back: the day-4 row's old
    # job_effective_date is before Lima's start, so that start is clamped to its snapshot.
    assert sorted(by_emp["E1"])[-2:] == [(day(3), "L4", "Lima"), (day(4), "L4", "Seattle")]
    assert story.runs["g4"].tables[dim_employee.TABLE].notes["clamped_effective_dates"] == 1


def test_the_trailing_window_reaches_back_from_the_newest_snapshot(story: Story) -> None:
    assert since(story, "g6") == day(7).isoformat()  # day 9 and the two before it
    assert since(story, "g7") == day(10).isoformat()  # after the newest: nothing to fold
    want = story.tables["g5"][dim_employee.TABLE]
    for run in ("g6", "g7"):
        assert want and story.tables[run][dim_employee.TABLE] == want


def test_a_version_without_role_starts_is_rebuilt_in_full(story: Story) -> None:
    """g7's dim_employee has no role_start_date, so it can't seed the fold: g8 builds in full
    and equals the full build of the same silver (ADR-0038)."""
    assert since(story, "g8") is None
    want = story.tables["g5"][dim_employee.TABLE]
    assert want and story.tables["g8"][dim_employee.TABLE] == want
    names = dim_employee.SCHEMA.fieldNames()
    role_starts = [
        dict(zip(names, values, strict=True))[dim_employee.ROLE_START]
        for values in story.tables["g8"][dim_employee.TABLE]
        if values[names.index(dim_employee.NATURAL)] is not None
    ]
    assert role_starts and None not in role_starts


def test_each_table_says_what_it_needs(spark: SparkSession, tmp_path: Path) -> None:
    lake = Lake(spark, LakePaths.from_root(tmp_path))
    with pytest.raises(
        gold.GoldInputError, match="run `hirestream run silver --source hris` first"
    ):
        gold.run(
            lake,
            RunContext("x1", STARTED),
            tables=[dim_employee.TABLE],
            as_of=AS_OF,
            reprocess_days=0,
        )
    with pytest.raises(gold.GoldInputError, match="no dim_employee yet"):
        gold.run(
            lake,
            RunContext("x2", STARTED),
            tables=[fct_employee_movement.TABLE],
            as_of=AS_OF,
            reprocess_days=0,
        )


def test_the_interview_fact_needs_dim_employee(spark: SparkSession, tmp_path: Path) -> None:
    lake = Lake(spark, LakePaths.from_root(tmp_path))
    with pytest.raises(gold.GoldInputError, match="no dim_employee yet"):
        gold.run(
            lake, RunContext("x3", STARTED), tables=["fct_interview"], as_of=AS_OF, reprocess_days=0
        )
