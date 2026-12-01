"""HRIS silver on a real tiny backfill's bronze (ADR-0023): every row equals Python's own reading
of the CSV, the counts equal the ground truth, and the export's chaos lands as ADR-0005 says."""

import csv
import gzip
import io
import json
import shutil
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import Row, SparkSession

from hirestream.generator.run import BackfillResult
from hirestream.transforms import silver_hris
from hirestream.transforms.common.lake import Lake, LakePaths
from hirestream.transforms.common.lineage import RunContext
from hirestream.transforms.silver_hris import QUARANTINE, SCHEMA, HrisSilverRun
from tests.pii import TEST_KEY, expected_email_hash
from tests.unit.transforms import live
from tests.unit.transforms.test_silver_hris import AS_OF, STARTED

pytestmark = pytest.mark.no_cover  # coverage comes from the hand-made tests


@dataclass
class Tiny:
    run: HrisSilverRun
    rows: dict[tuple[date, str], Row]
    rejected: list[Row]
    files: dict[str, list[dict[str, str]]]  # key -> rows as Python reads them, alias applied
    truth: dict[str, Any]


@pytest.fixture(scope="module")
def tiny(
    spark: SparkSession, backfill: BackfillResult, tmp_path_factory: pytest.TempPathFactory
) -> Tiny:
    source = backfill.manifest_path.parents[2]  # <lake>/_runs/<run_id>/manifest.json
    root = tmp_path_factory.mktemp("hris-tiny")
    shutil.copytree(source / "bronze" / "hris", root / "bronze" / "hris")  # never write into it
    lake = Lake(spark, LakePaths.from_root(root))
    result = silver_hris.run(lake, TEST_KEY, RunContext("t1", STARTED), mode="bulk", as_of=AS_OF)
    rows = live.table(lake, "hris", lake.paths.silver(silver_hris.TABLE), SCHEMA).collect()
    rejected = live.table(lake, "hris", lake.paths.quarantine("hris"), QUARANTINE).collect()
    files = {}
    for entry in backfill.simulation.files:
        text = gzip.decompress((source / entry.path).read_bytes()).decode()
        files[entry.path] = [
            {silver_hris.ALIASES.get(k, k): v for k, v in row.items()}
            for row in csv.DictReader(io.StringIO(text))
        ]
    truth = json.loads(Path(backfill.ground_truth_path).read_text())
    return Tiny(result, {(r.snapshot_date, r.employee_id): r for r in rows}, rejected, files, truth)


def test_counts_equal_the_ground_truth(tiny: Tiny) -> None:
    counts = tiny.run.record.counts
    assert counts["written"] == len(tiny.rows) == tiny.truth["hris"]["expected_silver_rows"]
    expected = {k: v for k, v in tiny.truth["expected_quarantine"]["hris"].items() if v}
    assert counts["quarantined"] == expected == {} and tiny.rejected == []
    assert counts["collapsed"] == 1
    assert counts["lines"] == sum(len(rows) for rows in tiny.files.values())


def test_every_snapshot_date_but_the_missing_one(tiny: Tiny) -> None:
    days = {d for d, _ in tiny.rows}
    assert days == {date.fromisoformat(k.split("=")[1][:10]) for k in tiny.files}
    missing = {date.fromisoformat(d) for d in tiny.truth["hris"]["missing_days"]}
    assert missing and not missing & days
    assert tiny.run.record.touched == tuple(sorted(days))


def test_the_duplicated_row_appears_once(tiny: Tiny) -> None:
    dup = tiny.truth["hris"]["duplicate"]
    key = (date.fromisoformat(dup["day"]), dup["employee_id"])
    assert key in tiny.rows  # one row per (date, employee) is the table's key


def test_the_renamed_day_keeps_its_managers(tiny: Tiny) -> None:
    renamed = [date.fromisoformat(d) for d in tiny.truth["hris"]["renamed_days"]]
    assert renamed
    for day in renamed:
        managers = [r.manager_id for (d, _), r in tiny.rows.items() if d == day]
        assert sum(m is not None for m in managers) > 0.9 * len(managers)
    assert tiny.run.record.counts["files_read"] == len(tiny.files)


def test_every_row_is_pythons_reading(tiny: Tiny) -> None:
    def date_or_none(text: str) -> date | None:
        return date.fromisoformat(text) if text else None

    checked = 0
    for key, rows in tiny.files.items():
        for n, raw in enumerate(rows, start=2):
            row = tiny.rows[(date.fromisoformat(raw["snapshot_date"]), raw["employee_id"])]
            if (row._source_file, row._source_line) != (key, n):
                continue  # the collapsed copy
            assert row.email_hash == expected_email_hash(raw["work_email"])
            for column in ("org", "team", "role_family", "job_level", "location_city",
                           "employment_status"):  # fmt: skip
                assert row[column] == raw[column]
            for column in ("manager_id", "ats_candidate_id"):
                assert row[column] == (raw[column] or None)
            for column in ("hire_date", "termination_date", "job_effective_date"):
                assert row[column] == date_or_none(raw[column])
            checked += 1
    assert checked == len(tiny.rows)
