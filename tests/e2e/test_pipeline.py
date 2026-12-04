"""The whole local pipeline through the CLI (SPEC §17's e2e-tiny, §20; ADR-0037).

The generator writes a temporary lake and loads a throwaway ATS database; `hirestream run
pipeline --mode bulk` runs every step in a process of its own against a throwaway warehouse, all
three DQ gates included; then the warehouse is checked against the generator's ground truth.
Last, the same day runs again under a new run id, as a second run of the daily chain would, and
must change no table's contents, in the lake or the warehouse (SPEC §20, ADR-0046). Each command
is the one a person types, run as they would run it. Tiny runs in CI on every pull request (`make
e2e`); dev is the slow local variant (`make e2e PRESET=dev`).
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg import sql
from pyspark.sql import SparkSession

from hirestream.dq import tables
from hirestream.transforms import gold
from hirestream.transforms.common import lineage
from hirestream.transforms.common.lake import Lake, LakePaths
from tests.pg import integration, throwaway_db
from tests.pii import TEST_SALT

pytestmark = [pytest.mark.e2e, integration]
RUN = "e2e"
RERUN = "e2e-again"
STORED = ("silver", "quarantine", "gold")
LIMIT = 45 * 60  # seconds per command: a hang fails the test with its output, not the job


def cli(env: dict[str, str], *args: str) -> str:
    done = subprocess.run(
        [sys.executable, "-m", "hirestream", *args],
        env=env,
        capture_output=True,
        text=True,
        timeout=LIMIT,
        check=False,
    )
    shown = " ".join(args)
    assert done.returncode == 0, (
        f"hirestream {shown}: exit {done.returncode}\n{done.stdout}\n{done.stderr}"
    )
    return done.stdout


def lake_contents(spark: SparkSession, root: Path) -> dict[str, str]:
    """Every live silver, quarantine and gold table's fingerprint, without the lineage columns:
    an incremental extract reads its last hour again, so the same ATS row can come from a later
    extract (ADR-0021), and a row's run is the run that wrote it."""
    lake = Lake(spark, LakePaths.from_root(root))
    return {
        name: lineage.content_fingerprint(tables.read(lake, name), lineage.LINEAGE_COLUMNS)
        for name in tables.names()
        if name.split(".", 1)[0] in STORED
    }


def warehouse_contents(conn: psycopg.Connection[Any]) -> dict[str, tuple[Any, ...] | None]:
    """Every gold table in the warehouse: its rows, and a hash of them in a fixed order."""
    query = "SELECT count(*), md5(coalesce(string_agg(md5(t::text), '' ORDER BY md5(t::text)), ''))"
    return {
        name: conn.execute(
            sql.SQL(query + " FROM {} AS t").format(sql.Identifier("gold", name))
        ).fetchone()
        for name in gold.TABLES
    }


def gate_results(conn: psycopg.Connection[Any], run_id: str) -> list[tuple[Any, ...]]:
    return conn.execute(
        "SELECT layer, count(*), count(*) FILTER (WHERE status = 'fail')"
        " FROM ops.dq_results WHERE run_id = %s GROUP BY 1 ORDER BY 1",
        (run_id,),
    ).fetchall()


def summary(conn: psycopg.Connection[Any], run_id: str) -> tuple[Any, ...]:
    """The run's row in ops.pipeline_runs (ADR-0048), and the sources its silver counts cover."""
    run = conn.execute(
        "SELECT status, steps, steps_succeeded, dq_failures FROM ops.pipeline_runs"
        " WHERE run_id = %s",
        (run_id,),
    ).fetchone()
    sources = conn.execute(
        "SELECT DISTINCT source FROM ops.pipeline_run_silver WHERE run_id = %s ORDER BY 1",
        (run_id,),
    ).fetchall()
    return run, [s for (s,) in sources]


@pytest.mark.parametrize("preset", ["tiny", pytest.param("dev", marks=pytest.mark.slow)])
def test_the_pipeline_end_to_end(preset: str, tmp_path: Path, spark: SparkSession) -> None:
    with throwaway_db() as ats, throwaway_db() as warehouse:
        env = {k: v for k, v in os.environ.items() if k != "HIRESTREAM_SLACK_WEBHOOK"}
        env.update(
            HIRESTREAM_ENV="local",
            HIRESTREAM_LAKE_ROOT=str(tmp_path / "lake"),
            HIRESTREAM_ATS_DSN=ats,
            HIRESTREAM_WAREHOUSE_DSN=warehouse,
            HIRESTREAM_PII_SALT=TEST_SALT,
        )
        cli(env, "generate", "backfill", "--preset", preset)
        ran = cli(env, "run", "pipeline", "--mode", "bulk", "--run-id", RUN)
        truth = cli(env, "metrics", "check-ground-truth")
        with psycopg.connect(warehouse, autocommit=True) as conn:
            gates = gate_results(conn, RUN)
            loaded = warehouse_contents(conn)
            published = summary(conn, RUN)
        built = lake_contents(spark, tmp_path / "lake")
        # The same day again, the daily mode, as a second run of hirestream_daily would.
        again = cli(env, "run", "pipeline", "--run-id", RERUN)
        with psycopg.connect(warehouse, autocommit=True) as conn:
            gates_again = gate_results(conn, RERUN)
            loaded_again = warehouse_contents(conn)
            published_again = summary(conn, RERUN)
        built_again = lake_contents(spark, tmp_path / "lake")
    for output in (ran, again):
        steps = [line for line in output.splitlines() if line.startswith("== ") and " in " in line]
        assert len(steps) == 13 and all(": ok in " in line for line in steps), output
        assert steps[-1].startswith("== summary: ok in"), output
    for results in (gates, gates_again):
        assert [layer for layer, _, _ in results] == ["gold", "silver", "warehouse"]
        assert all(failed == 0 for _, _, failed in results), results  # X-04's own included
    assert published == (("success", 12, 12, 0), ["ats", "hris", "jobboard", "scheduling"])
    assert published_again[0] == ("success", 12, 12, 0)
    assert [name for name, found in loaded.items() if found is None or found[0] == 0] == []
    assert len(built) == len(tables.SILVER) + len(gold.TABLES)
    assert built_again == built
    assert loaded_again == loaded
    lines = dict(line.split(": ", 1) for line in truth.splitlines() if ": " in line)
    for name in ("ats.hires", "ats.offers_accepted", "streams.jobboard", "streams.scheduling"):
        assert lines[name].startswith("pass"), (name, truth)
    assert "· fail 0 ·" in truth
