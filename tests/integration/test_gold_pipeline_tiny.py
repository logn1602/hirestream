"""fct_application_pipeline on tiny's real ATS and scheduling events (ADR-0027): the generator's
ATS loaded into Postgres, extracted and built into silver beside the tiny backfill's scheduling
bronze. The pipeline must reconcile with the ground truth (SPEC §13.2: hires, offers accepted and
declined by month x channel x internal). Then a hire becomes a no-start in the source, a late
correction (SPEC §6.6): the next incremental run must absorb it and equal a full rebuild."""

from __future__ import annotations

import json
import shutil
import time
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import psycopg
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from hirestream.generator.ats_sink import PostgresSink, RequisitionClock
from hirestream.generator.config import load_config
from hirestream.generator.run import BackfillResult
from hirestream.ingest.ats_extract import extract
from hirestream.transforms import fct_application_pipeline as pipeline
from hirestream.transforms import gold, silver_ats, silver_scheduling
from hirestream.transforms.common import stream_silver, versions
from hirestream.transforms.common.lake import Lake, LakePaths
from hirestream.transforms.common.lineage import RunContext
from hirestream.transforms.dim_source_channel import CHANNELS
from tests.pg import integration, throwaway_db
from tests.pii import TEST_KEY

pytestmark = [pytest.mark.integration, integration]

STARTED = datetime(2026, 1, 1, tzinfo=UTC)
Rows = dict[str, dict[str, Any]]  # application_id -> row


@dataclass
class Tiny:
    truth: dict[str, Any]
    channels: dict[int, str]  # channel_key -> channel
    runs: dict[str, gold.GoldRun]
    rows: dict[str, Rows]  # run -> rows, read right after it
    flipped: str  # the hire that became a no-start


def _flip_a_hire(dsn: str) -> str:
    """A hire who didn't start: the application and its stage change, an hour after the rest."""
    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            "SELECT application_id, (SELECT max(updated_at) FROM applications) + interval '1 hour'"
            " FROM applications WHERE status = 'hired' ORDER BY application_id LIMIT 1"
        ).fetchone()
        assert row is not None, "tiny has no hire"
        app_id, when = row
        conn.execute(
            "UPDATE applications SET status = 'no_start', status_reason = 'no_start',"
            " updated_at = %s WHERE application_id = %s",
            (when, app_id),
        )
        conn.execute(
            "INSERT INTO application_stage_changes (application_id, from_stage, to_stage,"
            " from_status, to_status, reason, changed_at, changed_by)"
            " VALUES (%s, 'offer', 'offer', 'hired', 'no_start', 'no_start', %s, 'system')",
            (app_id, when),
        )
    return str(app_id)


@pytest.fixture(scope="module")
def tiny(
    backfill: BackfillResult,
    base_config_path: Path,
    tmp_path_factory: pytest.TempPathFactory,
    spark: SparkSession,
) -> Iterator[Tiny]:
    config = load_config(base_config_path, "tiny")
    zones = {loc.city: ZoneInfo(loc.tz) for loc in config.org_model.locations}
    clock = RequisitionClock(backfill.manifest.seed, zones, config.scheduling.business_hours_local)
    source = backfill.manifest_path.parents[2]  # <lake>/_runs/<run_id>/manifest.json
    root = Path(tmp_path_factory.mktemp("tiny-pipeline"))
    shutil.copytree(source / "bronze" / "scheduling", root / "bronze" / "scheduling")
    lake = Lake(spark, LakePaths.from_root(root))
    runs: dict[str, gold.GoldRun] = {}
    rows: dict[str, Rows] = {}

    def build(run_id: str, mode: gold.GoldMode = "incremental") -> None:
        context = RunContext(run_id, STARTED)
        runs[run_id] = gold.run(
            lake, context, tables=[pipeline.TABLE], mode=mode, as_of=STARTED, reprocess_days=0
        )
        key = versions.Version(run_id).key(lake.paths.gold(pipeline.TABLE))
        rows[run_id] = {
            r.application_id: r.asDict() for r in lake.read_parquet(key, pipeline.SCHEMA).collect()
        }

    with throwaway_db() as dsn:
        PostgresSink(dsn).load(backfill.simulation.ats_snapshot, clock, overwrite=True)
        extract(lake, dsn, "x1")
        silver_ats.run(lake, TEST_KEY, RunContext("s1", STARTED), mode="incremental", as_of=STARTED)
        stream_silver.run(
            lake,
            silver_scheduling.stream_source(spark),
            RunContext("e1", STARTED),
            mode="bulk",
            as_of=STARTED,
            window=48,
        )
        build("g1")
        flipped = _flip_a_hire(dsn)
        time.sleep(1.05)  # extracts are named by the second they start in
        extract(lake, dsn, "x2")
        silver_ats.run(lake, TEST_KEY, RunContext("s2", STARTED), mode="incremental", as_of=STARTED)
        build("g2")
        build("g3", mode="full")
    names = [name for name, _ in CHANNELS]
    keyed = spark.createDataFrame([(n,) for n in names], "channel string")
    channels = {
        r.k: r.channel for r in keyed.select("channel", F.xxhash64("channel").alias("k")).collect()
    }
    truth = json.loads(Path(backfill.ground_truth_path).read_text())
    yield Tiny(truth, channels, runs, rows, flipped)


def _month(key: int | None) -> str | None:
    return None if key is None else f"{key // 10000:04d}-{key // 100 % 100:02d}"


def _counts(tiny: Tiny, rows: Rows, outcomes: set[str], milestone: str) -> Counter[tuple[Any, ...]]:
    return Counter(
        (_month(r[f"{milestone}_date_key"]), tiny.channels[r["channel_key"]], r["is_internal"])
        for r in rows.values()
        if r["outcome"] in outcomes
    )


def _truth(tiny: Tiny, table: str) -> Counter[tuple[Any, ...]]:
    return Counter(
        {(r["month"], r["channel"], r["internal"]): r["count"] for r in tiny.truth["ats"][table]}
    )


def test_the_pipeline_reconciles_with_the_ground_truth(tiny: Tiny) -> None:
    rows = tiny.rows["g1"]
    assert Counter(tiny.channels[r["channel_key"]] for r in rows.values()) == Counter(
        tiny.truth["ats"]["applications"]
    )
    assert _counts(tiny, rows, {"hired"}, "start") == _truth(tiny, "hires")
    assert _counts(tiny, rows, {"hired", "no_start"}, "offer_decision") == _truth(
        tiny, "offers_accepted"
    )
    assert _counts(tiny, rows, {"offer_declined"}, "offer_decision") == _truth(
        tiny, "offers_declined"
    )
    assert sum(_truth(tiny, "hires").values()) > 0  # the comparison isn't vacuous
    waiting = [
        r for r in rows.values() if r["outcome"] == "in_progress" and r["current_stage"] == "offer"
    ]
    assert len(waiting) == tiny.truth["ats"]["offers_pending"]


def test_a_late_no_start_is_absorbed_incrementally(tiny: Tiny) -> None:
    notes = tiny.runs["g2"].tables[pipeline.TABLE].notes
    assert notes["full"] is False and notes["updated"] == 1
    flipped = tiny.rows["g2"][tiny.flipped]
    assert (flipped["outcome"], flipped["start_date_key"], flipped["_updated_run_id"]) == (
        "no_start",
        None,
        "g2",
    )
    assert tiny.rows["g1"][tiny.flipped]["start_date_key"] is not None
    others = {a: r for a, r in tiny.rows["g2"].items() if a != tiny.flipped}
    assert others == {a: r for a, r in tiny.rows["g1"].items() if a != tiny.flipped}


def test_a_full_rebuild_equals_the_incremental_one(tiny: Tiny) -> None:
    assert tiny.rows["g3"] == tiny.rows["g2"]  # run stamps included
    assert tiny.runs["g3"].tables[pipeline.TABLE].notes["updated"] == 0
