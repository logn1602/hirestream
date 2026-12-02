"""fct_interview on a real tiny backfill (ADR-0028), checked as SPEC §13.2 checks stream-derived
data: counts within the injected loss, HT1 recovered within its band, and interviewer keys that
resolve (G-INT-03)."""

from __future__ import annotations

import json
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from hirestream.generator.run import BackfillResult
from hirestream.transforms import dim_employee, fct_interview, silver_hris, silver_scheduling
from hirestream.transforms.common import stream_silver, versions
from hirestream.transforms.common.lake import Lake, LakePaths
from hirestream.transforms.common.lineage import RunContext
from tests.conftest import BASE_CONFIG
from tests.pii import TEST_KEY
from tests.unit.transforms.test_silver_hris import AS_OF, STARTED

pytestmark = pytest.mark.no_cover  # coverage comes from the hand-made tests
SOFT_CAP = 4


@dataclass
class Tiny:
    stats: dict[str, Any]
    truth: dict[str, Any]
    band: list[float]


@pytest.fixture(scope="module")
def tiny(
    spark: SparkSession, backfill: BackfillResult, tmp_path_factory: pytest.TempPathFactory
) -> Tiny:
    source = backfill.manifest_path.parents[2]  # <lake>/_runs/<run_id>/manifest.json
    root = tmp_path_factory.mktemp("interview-tiny")
    for folder in ("scheduling", "hris"):  # never write into the backfill's lake
        shutil.copytree(source / "bronze" / folder, root / "bronze" / folder)
    lake = Lake(spark, LakePaths.from_root(root))
    stream_silver.run(
        lake,
        silver_scheduling.stream_source(spark),
        RunContext("e1", STARTED),
        mode="bulk",
        as_of=AS_OF,
        window=48,
    )
    silver_hris.run(lake, TEST_KEY, RunContext("h1", STARTED), mode="bulk", as_of=AS_OF)

    def live(source_name: str, table: str, schema: Any) -> Any:
        version = versions.live(lake, source_name)
        assert version is not None
        return lake.read_parquet(version.key(lake.paths.silver(table)), schema)

    events = live("scheduling", silver_scheduling.TABLE, silver_scheduling.SCHEDULING_EVENTS_SCHEMA)
    snapshots = live(silver_hris.SOURCE, silver_hris.TABLE, silver_hris.SCHEMA)
    employees = spark.createDataFrame(
        dim_employee.build(snapshots).table.collect(), dim_employee.SCHEMA
    )
    ats = backfill.simulation.ats_snapshot  # no ats-db here: the generator's own final state
    rows = fct_interview.build(
        events,
        employees,
        spark.createDataFrame(
            [(a.application_id, a.candidate_id) for a in ats.applications],
            "application_id string, candidate_id string",
        ),
        spark.createDataFrame([(c.candidate_id,) for c in ats.candidates], "candidate_id string"),
        spark.createDataFrame([(r.req_id,) for r in ats.requisitions], "req_id string"),
        SOFT_CAP,
    )
    done = F.col("final_status") == "completed"
    stats = rows.agg(
        F.count(F.lit(1)).alias("rows"),
        F.count_distinct("interview_id").alias("interviews"),
        F.count_distinct(F.when(done, F.col("interview_id"))).alias("completed"),
        F.count_if(F.col("feedback_submitted_at_utc").isNotNull()).alias("feedback"),
        F.count_if(F.col("interviewer_employee_sk") == -1).alias("unresolved"),
        F.median(F.when(F.col("is_overloaded"), F.col("feedback_latency_hours"))).alias("over"),
        F.median(F.when(~F.col("is_overloaded"), F.col("feedback_latency_hours"))).alias("normal"),
    ).first()
    assert stats is not None
    truth = json.loads(Path(backfill.ground_truth_path).read_text())
    band = yaml.safe_load(BASE_CONFIG.read_text())["calibration_targets"]["hidden_truth_bands"][
        "ht1"
    ]
    return Tiny(stats.asDict(), truth, band)


@pytest.mark.parametrize(
    ("measure", "event"),
    [
        ("interviews", "interview_scheduled"),
        ("completed", "interview_completed"),
        ("feedback", "feedback_submitted"),
    ],
)
def test_counts_are_the_truths_within_the_injected_loss(
    tiny: Tiny, measure: str, event: str
) -> None:
    stream = tiny.truth["streams"]["scheduling-service"]
    want = stream["events_by_type"][event]
    assert want - stream["unusable"] <= tiny.stats[measure] <= want


def test_ht1_is_recovered_within_its_band(tiny: Tiny) -> None:
    low, high = tiny.band
    ratio = tiny.stats["over"] / tiny.stats["normal"]
    assert low <= ratio <= high
    assert ratio == pytest.approx(tiny.truth["hidden_truths"]["ht1"]["ratio"], abs=0.1)


def test_every_interviewer_key_resolves(tiny: Tiny) -> None:
    assert tiny.stats["unresolved"] <= 0.001 * tiny.stats["rows"]  # G-INT-03
