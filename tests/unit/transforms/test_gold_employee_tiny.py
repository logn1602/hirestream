"""dim_employee and fct_employee_movement on a real tiny backfill (ADR-0026): they reconcile with
the ground truth, less the changes HRIS never exported, and every movement has a type."""

from __future__ import annotations

import json
import shutil
from collections import Counter
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession

from hirestream.generator.run import BackfillResult
from hirestream.transforms import dim_employee, fct_employee_movement, silver_hris
from hirestream.transforms.common import versions
from hirestream.transforms.common.lake import Lake, LakePaths
from hirestream.transforms.common.lineage import RunContext
from tests.pii import TEST_KEY
from tests.unit.transforms.employee_truth import differences
from tests.unit.transforms.test_silver_hris import AS_OF, STARTED

pytestmark = pytest.mark.no_cover  # coverage comes from the hand-made tests


@dataclass
class Tiny:
    versions: list[dict[str, Any]]
    movements: list[dict[str, Any]]
    truth: dict[str, Any]
    events: Counter[str]


@pytest.fixture(scope="module")
def tiny(
    spark: SparkSession, backfill: BackfillResult, tmp_path_factory: pytest.TempPathFactory
) -> Tiny:
    source = backfill.manifest_path.parents[2]  # <lake>/_runs/<run_id>/manifest.json
    root = tmp_path_factory.mktemp("employee-tiny")
    shutil.copytree(source / "bronze" / "hris", root / "bronze" / "hris")  # never write into it
    lake = Lake(spark, LakePaths.from_root(root))
    silver_hris.run(lake, TEST_KEY, RunContext("h1", STARTED), mode="bulk", as_of=AS_OF)
    live = versions.live(lake, silver_hris.SOURCE)
    assert live is not None
    snapshots = lake.read_parquet(
        live.key(lake.paths.silver(silver_hris.TABLE)), silver_hris.SCHEMA
    )
    built = dim_employee.build(snapshots).table.collect()
    employees = spark.createDataFrame(built, dim_employee.SCHEMA)
    ats = backfill.simulation.ats_snapshot  # no ats-db here: the generator's own final state
    hires = fct_employee_movement.internal_hires(
        spark.createDataFrame(
            [(a.application_id, a.candidate_id, a.status) for a in ats.applications],
            "application_id string, candidate_id string, status string",
        ),
        spark.createDataFrame(
            [(o.application_id, o.status, o.start_date) for o in ats.offers],
            "application_id string, status string, start_date date",
        ),
        spark.createDataFrame(
            [(c.candidate_id, c.is_internal, c.employee_id) for c in ats.candidates],
            "candidate_id string, is_internal boolean, employee_id string",
        ),
    )
    truth = json.loads(Path(backfill.ground_truth_path).read_text())
    start = date.fromisoformat(truth["window"]["sim_start"])
    movements = fct_employee_movement.build(employees, hires, start).collect()
    return Tiny(
        [r.asDict() for r in built],
        [r.asDict() for r in movements],
        truth,
        Counter(e.kind for e in backfill.simulation.events),
    )


def test_gold_reconciles_with_the_ground_truth(tiny: Tiny) -> None:
    assert differences(tiny.versions, tiny.movements, tiny.truth) == {}


def test_hires_and_leave_match_the_simulation(tiny: Tiny) -> None:
    """Types the truth doesn't count, against the simulation's own events (none held back)."""
    held = Counter(u["kind"] for u in tiny.truth["hris"]["unexported_changes"])
    types = Counter(m["movement_type"] for m in tiny.movements)
    for movement, event in (
        ("new_hire", "hire"),
        ("leave_start", "leave_start"),
        ("leave_end", "leave_end"),
    ):
        assert types[movement] == tiny.events[event] - held[event], movement


def test_the_check_notices_a_missing_promotion(tiny: Tiny) -> None:
    drop = next(i for i, m in enumerate(tiny.movements) if m["movement_type"] == "promotion")
    fewer = tiny.movements[:drop] + tiny.movements[drop + 1 :]
    assert set(differences(tiny.versions, fewer, tiny.truth)) == {"promotions_by_month"}
