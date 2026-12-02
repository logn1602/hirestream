"""fct_jobboard_event on a real tiny backfill (ADR-0029), against the truth's bot visitors (ground
truth version 4): no person is flagged, every bot that names itself is, and every bot the rules
miss is a spoofed one under the 60-views-in-10-minutes line ADR-0007 drew."""

from __future__ import annotations

import json
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, StructField, StructType

from hirestream.generator.run import BackfillResult
from hirestream.transforms import dim_employee, fct_jobboard_event, silver_hris, silver_jobboard
from hirestream.transforms.common import stream_silver, versions
from hirestream.transforms.common.lake import Lake, LakePaths
from hirestream.transforms.common.lineage import RunContext
from tests.pii import TEST_KEY
from tests.unit.transforms.test_silver_hris import AS_OF, STARTED

pytestmark = pytest.mark.no_cover  # coverage comes from the hand-made tests


@dataclass
class Tiny:
    rows: DataFrame  # the fact, each row tagged: is its visitor a bot, and a known-agent one?
    silver_rows: int
    truth: dict[str, Any]


@pytest.fixture(scope="module")
def tiny(
    spark: SparkSession, backfill: BackfillResult, tmp_path_factory: pytest.TempPathFactory
) -> Tiny:
    source = backfill.manifest_path.parents[2]  # <lake>/_runs/<run_id>/manifest.json
    root = tmp_path_factory.mktemp("jobboard-tiny")
    for folder in ("jobboard", "hris"):  # never write into the backfill's lake
        shutil.copytree(source / "bronze" / folder, root / "bronze" / folder)
    lake = Lake(spark, LakePaths.from_root(root))
    stream_silver.run(
        lake,
        silver_jobboard.stream_source(spark),
        RunContext("b1", STARTED),
        mode="bulk",
        as_of=AS_OF,
        window=48,
    )
    silver_hris.run(lake, TEST_KEY, RunContext("h1", STARTED), mode="bulk", as_of=AS_OF)

    def live(name: str, table: str, schema: Any) -> DataFrame:
        version = versions.live(lake, name)
        assert version is not None
        return lake.read_parquet(version.key(lake.paths.silver(table)), schema)

    events = live(
        silver_jobboard.BRONZE, silver_jobboard.TABLE, silver_jobboard.JOBBOARD_EVENTS_SCHEMA
    )
    snapshots = live(silver_hris.SOURCE, silver_hris.TABLE, silver_hris.SCHEMA)
    employees = spark.createDataFrame(
        dim_employee.build(snapshots).table.collect(), dim_employee.SCHEMA
    )
    requisitions = spark.createDataFrame(
        [(r.req_id,) for r in backfill.simulation.ats_snapshot.requisitions], "req_id string"
    )
    built = fct_jobboard_event.build(events, employees, requisitions)
    truth = json.loads(Path(backfill.ground_truth_path).read_text())
    jobboard = truth["jobboard"]
    known = set(jobboard["known_bot_agent_visitors"])
    pool = spark.createDataFrame(
        [(v, v in known) for v in jobboard["bot_visitors"]], "visitor_id string, known boolean"
    )
    tagged = built.join(pool, "visitor_id", "left").select(*built.columns, "known")
    schema = StructType([*built.schema.fields, StructField("known", BooleanType())])
    rows = spark.createDataFrame(tagged.collect(), schema).withColumn(
        "bot", F.col("known").isNotNull()
    )
    return Tiny(rows, events.count(), truth)


def test_every_silver_event_is_a_row(tiny: Tiny) -> None:
    stream = tiny.truth["streams"]["jobboard-web"]
    assert tiny.rows.count() == tiny.silver_rows == stream["expected_silver_events"]


def test_no_person_is_flagged_and_every_named_bot_is(tiny: Tiny) -> None:
    flagged_people = tiny.rows.where(F.col("is_suspected_bot") & ~F.col("bot")).count()
    missed_named = tiny.rows.where(~F.col("is_suspected_bot") & F.col("known")).count()
    assert (flagged_people, missed_named) == (0, 0)
    assert tiny.rows.where(F.col("is_suspected_bot")).count() > 0


def test_the_bots_that_pass_are_spoofed_and_slow(tiny: Tiny) -> None:
    window = (
        Window.partitionBy("visitor_id", "event_date_key")
        .orderBy(F.unix_millis("event_ts_utc"))
        .rangeBetween(-(fct_jobboard_event.RAPID_WINDOW_MS - 1), 0)
    )
    missed = tiny.rows.where(~F.col("is_suspected_bot") & F.col("bot")).withColumn(
        "_views", F.sum((F.col("event_type") == "job_view").cast("int")).over(window)
    )
    worst = missed.agg(F.max("_views").alias("views"), F.count_if("known").alias("named")).first()
    assert worst is not None
    assert worst["named"] == 0
    assert worst["views"] is None or worst["views"] <= fct_jobboard_event.RAPID_VIEWS
    caught = tiny.rows.where(F.col("is_suspected_bot")).count()
    bots = tiny.rows.where(F.col("bot")).count()
    assert caught >= 0.95 * bots  # ADR-0007: most bots break the rule


def test_internal_visitors_resolve_to_an_employee(tiny: Tiny) -> None:
    internal = tiny.rows.where(F.col("is_internal"))
    unresolved = internal.where(F.col("employee_sk") == -1).count()
    assert internal.count() > 0 and unresolved <= 0.001 * internal.count()
