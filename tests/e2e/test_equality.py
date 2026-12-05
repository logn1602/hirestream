"""Bulk against day by day at tiny (SPEC §15 and §20, ADR-0049): what `hirestream_backfill`
builds must equal what `hirestream_daily` builds one simulated day at a time.

The generator writes a tiny lake and loads a throwaway ATS database. One copy of the lake is
built in bulk for tiny's last day, as hirestream_backfill builds it. The other is built
incrementally for each day from the window's first to the last day bronze holds (late deliveries
land up to a week after `sim_end`), as hirestream_daily would build it. Then every silver,
quarantine and gold table must hold the same rows.

Each run takes the steps of `pipeline.steps()` that write the lake: the ATS extract, the HRIS
landing check, silver for each source and gold. The gates and the load write no table (the e2e
test runs them). The steps run their own CLI commands, but in this process, through Typer's
runner, so the 95 runs share one Spark session: through `hirestream run pipeline`, six JVMs
would start for each day.

`make equality` runs it, and so does CI's `equality` workflow (ADR-0050): after a merge that
changes the code it covers, every night, and on dispatch, but never on a pull request.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import time
from collections.abc import Mapping
from datetime import date, timedelta
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from hirestream import pipeline
from hirestream.cli import app
from hirestream.dq import tables
from hirestream.generator.config import load_config
from hirestream.transforms import gold
from hirestream.transforms.common import lineage
from hirestream.transforms.common.lake import Lake, LakePaths
from hirestream.transforms.fct_application_pipeline import UPDATED_RUN
from tests.cli import cli_runner, plain
from tests.pg import integration, throwaway_db
from tests.pii import TEST_SALT

pytestmark = [pytest.mark.e2e, pytest.mark.equality, integration]
BASE = Path(__file__).parents[2] / "config" / "generator" / "base.yaml"
STORED = ("silver", "quarantine", "gold")
BUILDS = ("ingest-ats", "ingest-hris", *(f"silver-{s}" for s in pipeline.SILVER_SOURCES), "gold")
STREAMS = ("scheduling", "jobboard")
# Not what a row holds: where and when it was read (an incremental extract reads its last hour
# again, so an ATS row can come from a later extract, ADR-0021), and the run that wrote it.
RUN_SCOPED = (*lineage.LINEAGE_COLUMNS, UPDATED_RUN)
LIMIT = 15 * 60  # seconds for the generator


def generate(env: Mapping[str, str]) -> None:
    done = subprocess.run(
        [sys.executable, "-m", "hirestream", "generate", "backfill", "--preset", "tiny"],
        env=dict(env),
        capture_output=True,
        text=True,
        timeout=LIMIT,
        check=False,
    )
    assert done.returncode == 0, f"generate: exit {done.returncode}\n{done.stdout}\n{done.stderr}"


def build(env: Mapping[str, str], day: date, mode: pipeline.Mode, run_id: str) -> float:
    """The chain's lake-writing steps for `day`, each its CLI command in this process; seconds."""
    runner = cli_runner()
    started = time.monotonic()
    for step in pipeline.steps(day, mode, run_id):
        if step.name not in BUILDS:
            continue
        result = runner.invoke(app, list(step.args), env=dict(env))
        assert result.exit_code == 0, (
            f"{day} {step.shown()}: exit {result.exit_code}\n{plain(result.output)}\n"
            f"{result.exception!r}"
        )
    return time.monotonic() - started


def last_day(root: Path) -> date:
    """The last day bronze holds: the latest arrival hour's day across the stream sources."""
    days = [
        date(int(y.name[5:]), int(m.name[3:]), int(d.name[3:]))
        for source in STREAMS
        for y in (root / "bronze" / source).glob("yyyy=*")
        for m in y.glob("mm=*")
        for d in m.glob("dd=*")
    ]
    assert days, f"no stream bronze under {root}"
    return max(days)


def contents(spark: SparkSession, root: Path) -> dict[str, str]:
    """Every live silver, quarantine and gold table's fingerprint, without run-scoped columns."""
    lake = Lake(spark, LakePaths.from_root(root))
    return {
        name: lineage.content_fingerprint(tables.read(lake, name), RUN_SCOPED)
        for name in tables.names()
        if name.split(".", 1)[0] in STORED
    }


def test_a_backfill_equals_the_daily_runs(tmp_path: Path) -> None:
    window = load_config(BASE, "tiny").window
    bulk_root, daily_root = tmp_path / "bulk", tmp_path / "daily"
    timings: list[tuple[date, float]] = []
    with throwaway_db() as ats:
        env = {k: v for k, v in os.environ.items() if k != "HIRESTREAM_SLACK_WEBHOOK"}
        env.update(HIRESTREAM_ENV="local", HIRESTREAM_ATS_DSN=ats, HIRESTREAM_PII_SALT=TEST_SALT)
        generate({**env, "HIRESTREAM_LAKE_ROOT": str(bulk_root)})
        shutil.copytree(bulk_root, daily_root)  # bronze and the generator's run, nothing built
        bulk_took = build(
            {**env, "HIRESTREAM_LAKE_ROOT": str(bulk_root)}, window.sim_end, "bulk", "backfill"
        )
        daily = {**env, "HIRESTREAM_LAKE_ROOT": str(daily_root)}
        end = last_day(daily_root)
        day = window.sim_start
        while day <= end:
            took = build(daily, day, "incremental", f"daily-{day:%Y%m%d}")
            timings.append((day, took))
            print(f"{day}: {took:.1f} s", file=sys.stderr, flush=True)
            day += timedelta(days=1)
    spark = SparkSession.getActiveSession()
    assert spark is not None  # the CLI's session, which every step joined
    built, again = contents(spark, bulk_root), contents(spark, daily_root)
    daily_took = sum(t for _, t in timings)
    print(
        f"bulk {bulk_took:.0f} s; {len(timings)} daily runs ({window.sim_start} .. {end}) "
        f"{daily_took:.0f} s, the slowest {max(t for _, t in timings):.1f} s",
        file=sys.stderr,
    )
    assert end > window.sim_end  # late deliveries: the daily runs go past the window
    assert len(built) == len(tables.SILVER) + len(gold.TABLES)
    assert [name for name in built if built[name] != again[name]] == []
