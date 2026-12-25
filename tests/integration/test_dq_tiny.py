"""The whole DQ catalog on tiny's real lake (ADR-0030): the generator's ATS loaded into Postgres
and extracted, every source built into silver, every gold table built, then both gates. Clean
data must pass every blocking check, since a gate that fails on it would stop every run; and a
real defect, one job board event kept twice, must stop the silver gate. Every step shares one run
id, as a pipeline run's steps do, so the checks of a run judge these silver runs (ADR-0031). The
same gold then loads into a fresh warehouse and verifies (ADR-0032)."""

from __future__ import annotations

import json
import shutil
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg
import pytest
from pyspark.sql import SparkSession

from hirestream.cloud import redshift_ops
from hirestream.config import load_dq_checks
from hirestream.dq import runner, tables
from hirestream.dq.runner import DqRun
from hirestream.dq.spec import RESULT_SCHEMA, CheckSpec
from hirestream.generator.ats_sink import PostgresSink, RequisitionClock
from hirestream.generator.config import load_config
from hirestream.generator.run import BackfillResult
from hirestream.ingest.ats_extract import extract
from hirestream.transforms import gold, silver_ats, silver_hris, silver_jobboard, silver_scheduling
from hirestream.transforms.common import stream_silver, versions
from hirestream.transforms.common.lake import Lake, LakePaths
from hirestream.transforms.common.lineage import RunContext
from hirestream.warehouse import connect, ground_truth, load, metrics
from hirestream.warehouse.gold_files import LocalLake
from tests.pg import integration, throwaway_db
from tests.pii import TEST_KEY
from tests.redshift import data_api

pytestmark = [pytest.mark.integration, integration]

REPO = Path(__file__).parents[2]
STARTED = datetime(2026, 1, 1, tzinfo=UTC)
AS_OF = datetime(2025, 4, 1, tzinfo=UTC)  # tiny ends 2025-03-31, the gates' logical date
RUN = "p1"  # the pipeline run every step belongs to


@dataclass
class Tiny:
    lake: Lake
    specs: tuple[CheckSpec, ...]
    gates: dict[str, DqRun]
    window: tuple[date, date]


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
    root = Path(tmp_path_factory.mktemp("dq-tiny"))
    for folder in ("scheduling", "jobboard", "hris"):  # never write into the backfill's lake
        shutil.copytree(source / "bronze" / folder, root / "bronze" / folder)
    shutil.copytree(source / "_runs", root / "_runs")  # gold reads the simulation window
    lake = Lake(spark, LakePaths.from_root(root))
    with throwaway_db() as dsn:
        PostgresSink(dsn).load(backfill.simulation.ats_snapshot, clock, overwrite=True)
        extract(lake, dsn, RUN)
    silver_ats.run(lake, TEST_KEY, RunContext(RUN, STARTED), mode="incremental", as_of=AS_OF)
    for module in (silver_scheduling, silver_jobboard):
        stream_silver.run(
            lake,
            module.stream_source(spark),
            RunContext(RUN, STARTED),
            mode="bulk",
            as_of=AS_OF,
            window=48,
        )
    silver_hris.run(lake, TEST_KEY, RunContext(RUN, STARTED), mode="bulk", as_of=AS_OF)
    gold.run(
        lake, RunContext(RUN, STARTED), tables=None, mode="full", as_of=AS_OF, reprocess_days=7
    )
    found = gold.generator_window(lake)
    window = (found.sim_start, found.sim_end)
    specs = load_dq_checks(REPO / "config" / "dq" / "checks.yaml")
    gates = {
        layer: runner.run(lake, specs, layer=layer, run_id=RUN, as_of=AS_OF, window=lambda: window)
        for layer in ("silver", "gold")
    }
    yield Tiny(lake, specs, gates, window)


def test_clean_data_passes_every_check(tiny: Tiny) -> None:
    for layer, gate in tiny.gates.items():
        assert len(gate.results) == sum(s.layer == layer for s in tiny.specs)
        found = {(r.spec.id, r.spec.table): (r.status, r.observed) for r in gate.results}
        assert {k: v for k, v in found.items() if v[0] != "pass"} == {}, layer
    by_id = {(r.spec.id, r.spec.table): r for gate in tiny.gates.values() for r in gate.results}
    assert by_id["S-JB-06", "silver.jobboard_events"].observed is not None  # four Mondays back
    assert 0 < (by_id["G-JB-02", "gold.fct_jobboard_event"].observed or 0) < 0.15  # some bots
    judged = [
        ("S-SCH-02", "silver.scheduling_events"),
        ("S-JB-02", "silver.jobboard_events"),
        ("S-JB-07", "silver.jobboard_events"),
        ("X-01", "state.silver_runs"),
        ("S-HR-02", "silver.hris_snapshots"),
    ]
    assert all(by_id[k].observed is not None for k in judged)  # each had a run or day to judge
    reconciled = {json.loads(row)["source"] for row in by_id["X-01", "state.silver_runs"].sample}
    assert reconciled == {"scheduling", "jobboard", "hris", "ats"}


def test_each_gate_records_its_results(tiny: Tiny) -> None:
    for layer, gate in tiny.gates.items():
        rows = tiny.lake.read_parquet(gate.record["results"], RESULT_SCHEMA).collect()
        assert sorted((r.check_id, r.table) for r in rows) == sorted(
            (s.id, s.table) for s in tiny.specs if s.layer == layer
        )
        assert {r.status for r in rows} == {"pass"} and {r.run_id for r in rows} == {RUN}
        record = tiny.lake.read_json(runner.record_key(tiny.lake, RUN, layer, gate.attempt))
        assert record["logical_date"] == "2025-03-31" and record["blocking_failures"] == []


def test_tiny_gold_loads_into_the_warehouse(tiny: Tiny, fresh_db: str) -> None:
    """Spark's Parquet, read by pyarrow and copied into Postgres, matches row for row and column
    by column, and a second load finds nothing to do (ADR-0032)."""
    lake = LocalLake.at(tiny.lake.paths)
    with psycopg.connect(fresh_db, autocommit=True) as conn:
        first = load.load(conn, lake, list(gold.TABLES), RUN)
        again = load.load(conn, lake, list(gold.TABLES), "p2")
        audits = conn.execute(b"SELECT count(*) FROM ops.load_audit WHERE status = 'loaded'")
        loaded = audits.fetchone()
    assert [t.status for t in first.tables] == ["loaded"] * len(gold.TABLES)
    assert {t.table: t.rows for t in first.tables}["fct_jobboard_event"] > 0
    assert [t.status for t in again.tables] == ["unchanged"] * len(gold.TABLES)
    assert loaded == (len(gold.TABLES),)


def test_tiny_matches_its_ground_truth_in_the_warehouse(
    tiny: Tiny, fresh_db: str, backfill: BackfillResult, base_config_path: Path
) -> None:
    """SPEC §13.2 on tiny (ADR-0035): every exact check passes; a hidden truth tiny is too small
    to show (its own acceptance doesn't fall across 55 offers, and its HT3 rests on 8 short-tenure
    applications) may only warn. HT3's applications match the truth's (ADR-0038)."""
    truth = json.loads(Path(backfill.ground_truth_path).read_text())
    config = load_config(base_config_path, "tiny")
    targets = config.calibration_targets.hidden_truth_bands
    bands = {name: tuple(getattr(targets, name)) for name in ("ht1", "ht2", "ht3")}
    long_in_role = config.workforce.mobility_propensity.tenure_in_role_threshold_days
    with psycopg.connect(fresh_db, autocommit=True) as conn:
        load.load(conn, LocalLake.at(tiny.lake.paths), list(gold.TABLES), RUN)
        metrics.refresh(conn)
        checks = ground_truth.check(connect.rows(conn), truth, bands, long_in_role)
        through_data_api = redshift_ops.rows(data_api(conn))  # as Redshift is asked (ADR-0066)
        assert ground_truth.check(through_data_api, truth, bands, long_in_role) == checks
    found = {c.name: (c.status, c.detail) for c in checks}
    exact = ("ats.hires", "ats.offers_accepted", "ats.offers_declined", "streams.jobboard")
    assert {name: found[name][0] for name in (*exact, "streams.scheduling", "workforce")} == {
        name: "pass" for name in (*exact, "streams.scheduling", "workforce")
    }, found
    assert found["ht2"][0] == "pass" and "counts exact" in found["ht2"][1]
    for name in ("ht1", "ht3", "ht4"):
        assert found[name][0] in ("pass", "warn"), found
    apps = truth["hidden_truths"]["ht3"]["applications"]
    assert f"applications {apps['long']:,} / {apps['short']:,} over" in found["ht3"][1], found


def test_an_event_kept_twice_stops_the_silver_gate(tiny: Tiny) -> None:
    """Last in the module: it publishes a broken job board version."""
    lake = tiny.lake
    pointer, root, schema = tables.location(lake, "silver.jobboard_events")
    live = versions.live(lake, pointer)
    assert live is not None
    events = lake.read_parquet(live.key(root), schema)
    broken = versions.Version("dup")
    events.unionByName(events.limit(1)).write.parquet(lake.paths.uri(broken.key(root)))
    versions.publish(lake, pointer, broken, replacing=live)
    unique = [s for s in tiny.specs if s.id == "S-JB-01"]
    gate = runner.run(
        lake, unique, layer="silver", run_id="dq2", as_of=AS_OF, window=lambda: tiny.window
    )
    assert [(r.spec.id, r.status, r.observed) for r in gate.blocked] == [("S-JB-01", "fail", 1.0)]
