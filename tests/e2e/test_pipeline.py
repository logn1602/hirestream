"""The whole local pipeline through the CLI (SPEC §17's e2e-tiny, §20; ADR-0037).

The generator writes a temporary lake and loads a throwaway ATS database; `hirestream run
pipeline --mode bulk` runs every step in a process of its own against a throwaway warehouse, all
three DQ gates included; then the warehouse is checked against the generator's ground truth.
Each command is the one a person types, run as they would run it. Tiny runs in CI on every pull
request (`make e2e`); dev is the slow local variant (`make e2e PRESET=dev`).
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import psycopg
import pytest
from psycopg import sql

from hirestream.transforms import gold
from tests.pg import integration, throwaway_db
from tests.pii import TEST_SALT

pytestmark = [pytest.mark.e2e, integration]
RUN = "e2e"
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


@pytest.mark.parametrize("preset", ["tiny", pytest.param("dev", marks=pytest.mark.slow)])
def test_the_pipeline_end_to_end(preset: str, tmp_path: Path) -> None:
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
            gates = conn.execute(
                "SELECT layer, count(*), count(*) FILTER (WHERE status = 'fail')"
                " FROM ops.dq_results WHERE run_id = %s GROUP BY 1 ORDER BY 1",
                (RUN,),
            ).fetchall()
            empty = [
                name
                for name in gold.TABLES
                if conn.execute(
                    sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier("gold", name))
                ).fetchone()
                == (0,)
            ]
    steps = [line for line in ran.splitlines() if line.startswith("== ") and " in " in line]
    assert len(steps) == 11 and all(": ok in " in line for line in steps), ran
    assert [layer for layer, _, _ in gates] == ["gold", "silver", "warehouse"]
    assert all(failed == 0 for _, _, failed in gates), gates  # the warehouse gate's own included
    assert empty == []
    lines = dict(line.split(": ", 1) for line in truth.splitlines() if ": " in line)
    for name in ("ats.hires", "ats.offers_accepted", "streams.jobboard", "streams.scheduling"):
        assert lines[name].startswith("pass"), (name, truth)
    assert "· fail 0 ·" in truth
