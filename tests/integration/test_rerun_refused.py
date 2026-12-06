"""T3.6's rerun of an earlier day, refused before it writes (ADR-0054), on tiny's real ATS.

T3.6's drill cleared an earlier day's run after the next day's had run. ATS silver didn't find
the cleared run's record in its live version, which the later run had rebuilt, so it rebuilt the
tables again, published them under the earlier run's name, and then failed with FileExistsError
on that run's touched file. Here the same days run through `run pipeline` as Airflow's tasks run
them, one `--step` at a time: r0 builds the ATS tables in bulk, the live tail lands a day, r1
extracts and rebuilds them, the tail lands the next, r2 does the same. Then r1 runs again: every
step and its summary are refused, and the lake and the warehouse are what they were, file for
file and row for row. Last, the same rerun outside the chain, the extract and ATS silver
themselves, takes the path the guard closes: it publishes under r1 and fails on the touched file,
so the state the chain refused was the one that breaks.
"""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
from collections.abc import Mapping
from datetime import date
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg import sql

from hirestream import pipeline
from hirestream.cli import app
from hirestream.pipeline import Step
from tests.cli import cli_runner, plain
from tests.pg import integration, throwaway_db
from tests.pii import TEST_SALT

pytestmark = [pytest.mark.integration, integration]
runner = cli_runner()
LIMIT = 10 * 60  # seconds for a generator command
DAYS = ("2025-03-28", "2025-03-29", "2025-03-30")  # tiny's window ends on 2025-03-31


def hirestream(env: Mapping[str, str], *args: str) -> None:
    """A generator command in a process of its own, as a person runs it."""
    done = subprocess.run(
        [sys.executable, "-m", "hirestream", *args],
        env=dict(env),
        capture_output=True,
        text=True,
        timeout=LIMIT,
        check=False,
    )
    assert done.returncode == 0, f"hirestream {' '.join(args)}:\n{done.stdout}\n{done.stderr}"


def in_process(step: Step, env: Mapping[str, str]) -> tuple[int, float | None]:
    """Each step's command in this process, so the steps share one Spark session."""
    result = runner.invoke(app, list(step.args), env=dict(env))
    if result.exit_code != 0:
        print(f"{step.shown()}: exit {result.exit_code}\n{result.output}", file=sys.stderr)
    return result.exit_code, None


def run(*args: str) -> tuple[int, str]:
    result = runner.invoke(app, ["run", *args])
    return result.exit_code, plain(result.output)


def step(day: str, run_id: str, name: str, mode: str = "incremental") -> tuple[int, str]:
    return run("pipeline", "--date", day, "--mode", mode, "--run-id", run_id, "--step", name)


def summary(day: str, run_id: str) -> tuple[int, str]:
    states = json.dumps({"ingest-ats": "success", "silver-ats": "success"})
    return run("summary", "--date", day, "--run-id", run_id, "--states", states)


def files(root: Path) -> dict[str, str]:
    """Every folder and file under the lake, each file by the hash of its bytes."""
    return {
        p.relative_to(root).as_posix(): (
            "dir" if p.is_dir() else hashlib.sha256(p.read_bytes()).hexdigest()
        )
        for p in sorted(root.rglob("*"))
    }


def ops(dsn: str) -> dict[str, list[tuple[Any, ...]]]:
    """Every row of every ops table: the summaries and the DQ results they copied."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        names = [
            name
            for (name,) in conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'ops'"
                " ORDER BY 1"
            ).fetchall()
        ]
        return {
            name: sorted(
                conn.execute(
                    sql.SQL("SELECT * FROM {}").format(sql.Identifier("ops", name))
                ).fetchall(),
                key=repr,
            )
            for name in names
        }


def test_a_rerun_behind_a_later_run_is_refused_before_it_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "lake"
    with throwaway_db() as ats, throwaway_db() as warehouse:
        env = {k: v for k, v in os.environ.items() if k != "HIRESTREAM_SLACK_WEBHOOK"}
        env.update(
            HIRESTREAM_ENV="local",
            HIRESTREAM_LAKE_ROOT=str(root),
            HIRESTREAM_ATS_DSN=ats,
            HIRESTREAM_WAREHOUSE_DSN=warehouse,
            HIRESTREAM_PII_SALT=TEST_SALT,
        )
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        monkeypatch.delenv("HIRESTREAM_SLACK_WEBHOOK", raising=False)
        monkeypatch.setattr(pipeline, "execute", in_process)
        hirestream(env, "generate", "backfill", "--preset", "tiny", "--hold-back-days", "3")

        # r0 builds ATS silver in bulk; r1 and r2 each extract a landed day and rebuild it.
        for name in ("ingest-ats", "silver-ats"):
            assert step(DAYS[0], "r0", name, "bulk")[0] == 0
        for day, run_id in zip(DAYS[1:], ("r1", "r2"), strict=True):
            hirestream(env, "generate", "live-tail", "--through", day, "--seconds-per-day", "0")
            for name in ("ingest-ats", "silver-ats"):
                assert step(day, run_id, name)[0] == 0
            if run_id == "r1":  # its summary, published while it was the latest run
                code, out = summary(day, run_id)
                assert code == 0 and "published: ops.pipeline_runs" in out, out
        pointer = root / "state" / "current" / "ats.json"
        assert json.loads(pointer.read_text())["version"] == "r2"
        touched = root / "state" / "touched_partitions" / "r1" / "ats.json"
        assert touched.exists()
        lake_before, warehouse_before = files(root), ops(warehouse)

        # r1 again, as a whole-run clear runs it: each task, then the teardown.
        for name in [
            s.name for s in pipeline.steps(date.fromisoformat(DAYS[1]), "incremental", "r1")
        ]:
            code, out = step(DAYS[1], "r1", name)
            assert code == 1, (name, out)
            assert "refused: run r1 (2025-03-29) isn't the latest run: r2 (2025-03-30)" in out
        code, out = summary(DAYS[1], "r1")
        assert code == 0 and "RUN REFUSED r1 for 2025-03-29" in out, out
        assert "nothing published" in out
        # The whole chain at once, and the earlier day under a run id of its own.
        assert run("pipeline", "--date", DAYS[1], "--run-id", "r1")[0] == 1
        code, out = step(DAYS[1], "r1-again", "ingest-ats")
        assert code == 1 and "2025-03-29 is before 2025-03-30, which r2 ran" in out, out
        assert files(root) == lake_before
        assert ops(warehouse) == warehouse_before

        # The same rerun outside the chain: the extract and ATS silver, under r1.
        assert runner.invoke(app, ["ingest", "ats", "--run-id", "r1"]).exit_code == 0
        rebuilt = runner.invoke(
            app,
            ["run", "silver", "--source", "ats", "--mode", "incremental",
             "--as-of", "2025-03-30T00:00:00Z", "--run-id", "r1"],
        )  # fmt: skip
    assert isinstance(rebuilt.exception, FileExistsError), rebuilt.output
    assert str(rebuilt.exception) == "state/touched_partitions/r1/ats.json"
    published = json.loads(pointer.read_text())
    assert (published["version"], published["previous"]) == ("r1", "r2")
