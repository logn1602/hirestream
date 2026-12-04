"""The smoke run's orchestration (ADR-0037): its chain, its own lake and databases, and its
report. The steps are faked here; `make smoke` runs them for real."""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from hirestream import smoke
from hirestream.pipeline import Step
from tests.pg import integration, throwaway_db

DAY = date(2025, 3, 31)
CONFIG = Path("config/generator/base.yaml")
NOW = datetime(2026, 12, 2, 21, 0, tzinfo=UTC)


class Databases:
    """Stands in for `throwaway_database`: records what was made and dropped."""

    def __init__(self) -> None:
        self.made: list[tuple[str, str]] = []
        self.dropped: list[str] = []

    @contextmanager
    def __call__(self, server: str, name: str) -> Iterator[str]:
        self.made.append((server, name))
        try:
            yield f"dbname={name} host=fake"
        finally:
            self.dropped.append(name)


class Steps:
    def __init__(self, fail: str | None = None) -> None:
        self.fail = fail
        self.envs: dict[str, dict[str, str]] = {}

    def __call__(self, step: Step, env: Mapping[str, str]) -> tuple[int, float | None]:
        self.envs[step.name] = dict(env)
        return (1 if step.name == self.fail else 0), 100.0


def test_the_chain_generates_runs_bulk_by_table_and_checks_the_truth() -> None:
    chain = smoke.chain("dev", DAY, "s1", ["dim_date", "dim_employee"], config=CONFIG, seed=7)
    assert chain[0] == Step(
        "generate",
        ("generate", "backfill", "--preset", "dev", "--config", str(CONFIG), "--seed", "7",
         "--run-id", "s1"),
        spark=False,
    )  # fmt: skip
    assert [s.name for s in chain][-6:] == [
        "gold-dim_employee", "dq-gold", "load", "dq-warehouse", "metrics", "ground-truth",
    ]  # fmt: skip
    assert chain[-1].args == ("metrics", "check-ground-truth", "--config", str(CONFIG))
    assert "--full" in chain[1].args  # bulk: a new ATS baseline
    unseeded = smoke.chain("tiny", DAY, "s1", [], config=CONFIG, seed=None)
    assert "--seed" not in unseeded[0].args


def run(tmp_path: Path, steps: Steps, dbs: Databases, *, keep: bool) -> smoke.SmokeRun:
    return smoke.run_smoke(
        "tiny",
        DAY,
        ["dim_date"],
        config=CONFIG,
        seed=None,
        work_dir=tmp_path,
        keep=keep,
        ats_server="ats-server",
        warehouse_server="wh-server",
        environ={"PATH": "/bin", "HIRESTREAM_SLACK_WEBHOOK": "https://hooks.example/x"},
        execute=steps,
        databases=dbs,
        now=NOW,
    )


def test_a_smoke_runs_in_a_lake_and_databases_of_its_own(tmp_path: Path) -> None:
    steps, dbs = Steps(), Databases()
    done = run(tmp_path, steps, dbs, keep=False)
    assert done.ok and done.planned == len(done.results) == 14
    assert done.run_id.startswith("smoke-tiny-20261202T210000Z-")
    assert [server for server, _ in dbs.made] == ["ats-server", "wh-server"]
    assert sorted(dbs.dropped) == sorted(name for _, name in dbs.made)
    env = steps.envs["load"]
    assert env["HIRESTREAM_LAKE_ROOT"] == str(done.folder / "lake")
    assert env["HIRESTREAM_ATS_DSN"] == f"dbname={dbs.made[0][1]} host=fake"
    assert env["HIRESTREAM_WAREHOUSE_DSN"] == f"dbname={dbs.made[1][1]} host=fake"
    assert len(env["HIRESTREAM_PII_SALT"]) == 64 and env["PATH"] == "/bin"
    assert "HIRESTREAM_SLACK_WEBHOOK" not in env  # a smoke alerts nobody
    assert "JAVA_TOOL_OPTIONS" in steps.envs["silver-hris"]  # measured
    assert done.lake is None and not (done.folder / "lake").exists()
    report = json.loads((done.folder / "report.json").read_text())
    assert report["ok"] and report["steps"][0]["step"] == "generate"
    assert report["steps"][0]["max_rss_mib"] == 100 and report["steps"][0]["heap"] is None
    text = (done.folder / "report.md").read_text()
    assert "every step passed" in text and "ground-truth" in text


def test_a_failed_step_stops_the_smoke_and_still_drops_its_databases(tmp_path: Path) -> None:
    steps, dbs = Steps(fail="dq-silver"), Databases()
    done = run(tmp_path, steps, dbs, keep=True)
    assert not done.ok and done.results[-1].step.name == "dq-silver"
    assert len(dbs.dropped) == 2
    assert done.lake == done.folder / "lake" and done.lake.is_dir()  # kept
    assert "stopped: a step failed" in (done.folder / "report.md").read_text()


@integration
@pytest.mark.integration
def test_a_throwaway_database_is_made_and_dropped() -> None:
    import psycopg

    with throwaway_db() as server:
        with smoke.throwaway_database(server, "hs_smoke_t") as dsn, psycopg.connect(dsn) as conn:
            assert conn.execute("SELECT current_database()").fetchone() == ("hs_smoke_t",)
        with psycopg.connect(server, autocommit=True) as conn:
            found = conn.execute("SELECT 1 FROM pg_database WHERE datname = 'hs_smoke_t'")
            assert found.fetchone() is None
