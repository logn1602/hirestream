"""The whole DQ catalog on tiny's real lake (ADR-0030): the generator's ATS loaded into Postgres
and extracted, every source built into silver, every gold table built, then both gates. Clean
data must pass every blocking check, since a gate that fails on it would stop every run; and a
real defect, one job board event kept twice, must stop the silver gate."""

from __future__ import annotations

import shutil
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from pyspark.sql import SparkSession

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
from tests.pg import integration, throwaway_db
from tests.pii import TEST_KEY

pytestmark = [pytest.mark.integration, integration]

REPO = Path(__file__).parents[2]
STARTED = datetime(2026, 1, 1, tzinfo=UTC)
AS_OF = datetime(2025, 4, 1, tzinfo=UTC)  # tiny ends 2025-03-31, the gates' logical date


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
        extract(lake, dsn, "x1")
    silver_ats.run(lake, TEST_KEY, RunContext("s1", STARTED), mode="incremental", as_of=AS_OF)
    for name, module in (("sched", silver_scheduling), ("board", silver_jobboard)):
        stream_silver.run(
            lake,
            module.stream_source(spark),
            RunContext(name, STARTED),
            mode="bulk",
            as_of=AS_OF,
            window=48,
        )
    silver_hris.run(lake, TEST_KEY, RunContext("h1", STARTED), mode="bulk", as_of=AS_OF)
    gold.run(
        lake, RunContext("g1", STARTED), tables=None, mode="full", as_of=AS_OF, reprocess_days=7
    )
    found = gold.generator_window(lake)
    window = (found.sim_start, found.sim_end)
    specs = load_dq_checks(REPO / "config" / "dq" / "checks.yaml")
    gates = {
        layer: runner.run(
            lake, specs, layer=layer, run_id="dq1", as_of=AS_OF, window=lambda: window
        )
        for layer in ("silver", "gold")
    }
    yield Tiny(lake, specs, gates, window)


def test_clean_data_passes_every_check(tiny: Tiny) -> None:
    for layer, gate in tiny.gates.items():
        assert len(gate.results) == sum(s.layer == layer for s in tiny.specs)
        found = {(r.spec.id, r.spec.table): (r.status, r.observed) for r in gate.results}
        assert {k: v for k, v in found.items() if v[0] != "pass"} == {}, layer
    by_id = {r.spec.id: r for gate in tiny.gates.values() for r in gate.results}
    assert by_id["S-JB-06"].observed is not None  # tiny has four Mondays before 2025-03-31
    assert 0 < (by_id["G-JB-02"].observed or 0) < 0.15  # bots, but not too many


def test_each_gate_records_its_results(tiny: Tiny) -> None:
    for layer, gate in tiny.gates.items():
        rows = tiny.lake.read_parquet(gate.record["results"], RESULT_SCHEMA).collect()
        assert sorted((r.check_id, r.table) for r in rows) == sorted(
            (s.id, s.table) for s in tiny.specs if s.layer == layer
        )
        assert {r.status for r in rows} == {"pass"} and {r.run_id for r in rows} == {"dq1"}
        record = tiny.lake.read_json(runner.record_key(tiny.lake, "dq1", layer, gate.attempt))
        assert record["logical_date"] == "2025-03-31" and record["blocking_failures"] == []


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
