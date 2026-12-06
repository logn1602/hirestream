"""`hirestream run pipeline` and `run smoke` (ADR-0037), with the steps faked: what each runs,
in what order, and how it stops. The e2e test runs them for real (tests/e2e)."""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path

import pytest

from hirestream.cli import app
from hirestream.config import PipelineConfig, SparkConfig
from hirestream.pipeline import Step
from tests.cli import cli_runner, plain

runner = cli_runner()
CONFIG = Path(__file__).parents[2] / "config" / "generator" / "base.yaml"


class Steps:
    def __init__(self, fail: str | None = None) -> None:
        self.fail = fail
        self.ran: list[Step] = []

    def __call__(self, step: Step, env: Mapping[str, str]) -> tuple[int, float | None]:
        self.ran.append(step)
        return (1 if step.name == self.fail else 0), 80.0


@pytest.fixture
def lake(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A lake holding one generator run that ends on 2025-12-31."""
    root = tmp_path / "lake"
    run = root / "_runs" / "g1"
    run.mkdir(parents=True)
    window = {"sim_start": "2025-01-01", "sim_end": "2025-12-31"}
    (run / "manifest.json").write_text(json.dumps({"window": window}))
    monkeypatch.setenv("HIRESTREAM_LAKE_ROOT", str(root))
    return root


def test_run_pipeline_runs_the_chain_for_the_lakes_last_day(
    lake: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    steps = Steps()
    monkeypatch.setattr("hirestream.pipeline.execute", steps)
    result = runner.invoke(app, ["run", "pipeline", "--mode", "bulk", "--run-id", "p1"])
    assert result.exit_code == 0, result.output
    out = plain(result.output)
    assert "run_id=p1 date=2025-12-31 as_of=2026-01-01T00:00:00Z mode=bulk" in out
    assert [s.name for s in steps.ran][:3] == ["ingest-ats", "ingest-hris", "silver-scheduling"]
    assert len(steps.ran) == 13 and [s.name for s in steps.ran[-2:]] == ["metrics", "summary"]
    summary = steps.ran[-1].args
    states = json.loads(summary[summary.index("--states") + 1])
    assert len(states) == 12 and set(states.values()) == {"success"}
    assert summary[:8] == (
        "run",
        "summary",
        "--date",
        "2025-12-31",
        "--mode",
        "bulk",
        "--run-id",
        "p1",
    )
    assert (
        "== gold: hirestream run gold --mode full --as-of 2026-01-01T00:00:00Z --run-id p1" in out
    )
    assert "== gold: ok in" in out and "total" in out


def test_run_pipeline_names_its_own_run_and_takes_a_date(
    lake: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    steps = Steps()
    monkeypatch.setattr("hirestream.pipeline.execute", steps)
    result = runner.invoke(app, ["run", "pipeline", "--date", "2025-06-30"])
    assert result.exit_code == 0, result.output
    out = plain(result.output)
    assert "date=2025-06-30 as_of=2025-07-01T00:00:00Z mode=incremental" in out
    run_id = steps.ran[0].args[-1]
    assert steps.ran[1].args == ("ingest", "hris", "--date", "2025-06-30")
    unnamed = {"ingest-hris", "metrics"}  # a check of the day's file, and views
    assert "-pipeline-" in run_id
    assert all(run_id in s.args for s in steps.ran if s.name not in unnamed)


def test_run_pipeline_stops_at_a_failed_gate(lake: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    steps = Steps(fail="dq-silver")
    monkeypatch.setattr("hirestream.pipeline.execute", steps)
    result = runner.invoke(app, ["run", "pipeline", "--run-id", "p2"])
    assert result.exit_code == 1
    assert [s.name for s in steps.ran[-2:]] == ["dq-silver", "summary"] and len(steps.ran) == 8
    out = plain(result.output)
    assert "== dq-silver: failed (exit 1)" in out and "== summary: ok in" in out
    assert "run pipeline: dq-silver failed; not run: gold, dq-gold, load" in out
    summary = steps.ran[-1].args
    states = json.loads(summary[summary.index("--states") + 1])
    assert (states["silver-hris"], states["dq-silver"], states["gold"], states["metrics"]) == (
        "success",
        "failed",
        "upstream_failed",
        "upstream_failed",
    )


def test_run_pipeline_fails_when_its_summary_isnt_published(
    lake: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    steps = Steps(fail="summary")
    monkeypatch.setattr("hirestream.pipeline.execute", steps)
    result = runner.invoke(app, ["run", "pipeline", "--run-id", "p3"])
    assert result.exit_code == 1 and steps.ran[-1].name == "summary"
    assert "run pipeline: the run's summary wasn't published" in plain(result.output)


def test_run_pipeline_runs_one_step_as_an_airflow_task_does(
    lake: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    steps = Steps()
    monkeypatch.setattr("hirestream.pipeline.execute", steps)
    args = ["run", "pipeline", "--date", "2025-03-31", "--run-id", "d1", "--step", "silver-ats"]
    result = runner.invoke(app, args)
    assert result.exit_code == 0, result.output
    assert [s.name for s in steps.ran] == ["silver-ats"]
    assert steps.ran[0].args == (
        "run", "silver", "--source", "ats", "--mode", "incremental",
        "--as-of", "2025-04-01T00:00:00Z", "--run-id", "d1",
    )  # fmt: skip
    assert "mode=incremental step=silver-ats" in plain(result.output)


def test_a_failed_step_fails_the_command(lake: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    steps = Steps(fail="dq-gold")
    monkeypatch.setattr("hirestream.pipeline.execute", steps)
    result = runner.invoke(app, ["run", "pipeline", "--run-id", "d2", "--step", "dq-gold"])
    assert result.exit_code == 1 and [s.name for s in steps.ran] == ["dq-gold"]
    out = plain(result.output)
    assert "run pipeline: dq-gold failed" in out and "not run" not in out


def registered(lake: Path) -> list[str]:
    return sorted(p.name for p in (lake / "state" / "chain_runs" / "g1").glob("*.json"))


def test_a_step_of_a_run_behind_a_later_one_is_refused_before_it_runs(
    lake: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T3.6's whole-run clear of an earlier day, task by task (ADR-0054)."""
    steps = Steps()
    monkeypatch.setattr("hirestream.pipeline.execute", steps)
    for day, run_id in (("2025-03-23", "d1"), ("2025-03-24", "d2")):
        args = ["run", "pipeline", "--date", day, "--run-id", run_id, "--step", "silver-ats"]
        result = runner.invoke(app, args)
        assert result.exit_code == 0, result.output
        assert f"run register: {run_id} for {day}, registered" in plain(result.output)
    assert registered(lake) == ["d1.json", "d2.json"] and len(steps.ran) == 2
    args = ["run", "pipeline", "--date", "2025-03-23", "--run-id", "d1", "--step", "silver-ats"]
    result = runner.invoke(app, args)
    assert result.exit_code == 1 and len(steps.ran) == 2
    assert (
        "run pipeline: refused: run d1 (2025-03-23) isn't the latest run: d2 (2025-03-24) "
        "started after it" in plain(result.output)
    )
    assert "Nothing was written" in plain(result.output)
    assert registered(lake) == ["d1.json", "d2.json"]


def test_a_whole_run_for_an_earlier_day_runs_nothing(
    lake: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    steps = Steps()
    monkeypatch.setattr("hirestream.pipeline.execute", steps)
    result = runner.invoke(app, ["run", "pipeline", "--run-id", "late"])  # 2025-12-31
    assert result.exit_code == 0, result.output
    steps.ran.clear()
    result = runner.invoke(app, ["run", "pipeline", "--date", "2025-12-30"])
    assert result.exit_code == 1 and steps.ran == []  # no step, and no summary either
    out = plain(result.output)
    assert "refused: 2025-12-30 is before 2025-12-31, which late ran" in out
    assert registered(lake) == ["late.json"]


def test_run_pipeline_keeps_its_register_per_generator_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HIRESTREAM_LAKE_ROOT", str(tmp_path / "bare"))
    steps = Steps()
    monkeypatch.setattr("hirestream.pipeline.execute", steps)
    result = runner.invoke(app, ["run", "pipeline", "--date", "2025-03-31", "--run-id", "d1"])
    assert result.exit_code == 1 and steps.ran == []
    assert "the chain's run register is kept per generator run" in plain(result.output)


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--step", "gold"], "a single step needs the run's id"),
        (["--step", "gold-facts", "--run-id", "d3"], "no step 'gold-facts': choose from"),
    ],
)
def test_run_pipeline_refuses_a_step_it_cant_run(
    lake: Path, args: list[str], message: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    steps = Steps()
    monkeypatch.setattr("hirestream.pipeline.execute", steps)
    result = runner.invoke(app, ["run", "pipeline", *args])
    assert result.exit_code == 2 and message in plain(result.output)
    assert steps.ran == []


def test_run_pipeline_needs_a_date_when_the_lake_has_no_single_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HIRESTREAM_LAKE_ROOT", str(tmp_path / "empty"))
    result = runner.invoke(app, ["run", "pipeline"])
    assert result.exit_code == 2 and "pass --date" in plain(result.output)


def test_run_pipeline_needs_a_local_lake_for_its_default_date(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = PipelineConfig(env="cloud", lake_root="s3a://bucket/lake", dq_checks=Path("x"))
    monkeypatch.setattr("hirestream.config.load_pipeline_config", lambda: config)
    result = runner.invoke(app, ["run", "pipeline"])
    assert result.exit_code == 2 and "isn't local: pass a date" in plain(result.output)


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--mode", "weekly"], "choose from incremental, bulk"),
        (["--date", "31/12/2025"], "not a YYYY-MM-DD date"),
    ],
)
def test_run_pipeline_rejects_bad_arguments(args: list[str], message: str) -> None:
    result = runner.invoke(app, ["run", "pipeline", *args])
    assert result.exit_code == 2 and message in plain(result.output)


class Databases:
    def __init__(self) -> None:
        self.dropped: list[str] = []

    @contextmanager
    def __call__(self, server: str, name: str) -> Iterator[str]:
        try:
            yield f"dbname={name}"
        finally:
            self.dropped.append(name)


@pytest.fixture
def servers(monkeypatch: pytest.MonkeyPatch) -> Databases:
    monkeypatch.setenv("HIRESTREAM_ATS_DSN", "dbname=ats")
    monkeypatch.setenv("HIRESTREAM_WAREHOUSE_DSN", "dbname=warehouse")
    dbs = Databases()
    monkeypatch.setattr("hirestream.smoke.throwaway_database", dbs)
    return dbs


def test_run_smoke_measures_every_step(
    tmp_path: Path, servers: Databases, monkeypatch: pytest.MonkeyPatch
) -> None:
    steps = Steps()
    monkeypatch.setattr("hirestream.pipeline.execute", steps)
    args = [
        "run",
        "smoke",
        "--preset",
        "tiny",
        "--work-dir",
        str(tmp_path),
        "--config",
        str(CONFIG),
    ]
    result = runner.invoke(app, args)
    assert result.exit_code == 0, result.output
    out = plain(result.output)
    assert "smoke: preset=tiny date=2025-03-31, gold split by table, measured" in out
    assert steps.ran[0].name == "generate" and steps.ran[-1].name == "ground-truth"
    assert "gold-dim_employee" in [s.name for s in steps.ran]
    assert "peak RSS heap max after GC after old GC full GCs" in out and "report=" in out
    assert len(servers.dropped) == 2


def test_run_smoke_reports_a_failed_step(
    tmp_path: Path, servers: Databases, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("hirestream.pipeline.execute", Steps(fail="silver-hris"))
    args = ["run", "smoke", "--preset", "tiny", "--work-dir", str(tmp_path), "--keep-lake"]
    result = runner.invoke(app, [*args, "--config", str(CONFIG)])
    assert result.exit_code == 1
    out = plain(result.output)
    assert "run smoke: silver-hris failed" in out and "lake=" in out


def test_run_smoke_measures_only_the_default_heap(
    servers: Databases, monkeypatch: pytest.MonkeyPatch
) -> None:
    sized = PipelineConfig(
        env="local", lake_root="/tmp/x", dq_checks=Path("x"), spark=SparkConfig(driver_memory="2g")
    )
    monkeypatch.setattr("hirestream.config.load_pipeline_config", lambda: sized)
    result = runner.invoke(app, ["run", "smoke", "--preset", "tiny", "--config", str(CONFIG)])
    assert result.exit_code == 2
    assert "measures Spark's default 1 GB heap, but config/pipeline sets" in plain(result.output)


def test_run_smoke_needs_both_servers(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ("HIRESTREAM_ATS_DSN", "ATS_DB_NAME", "HIRESTREAM_WAREHOUSE_DSN"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.delenv("WAREHOUSE_DB_NAME", raising=False)
    result = runner.invoke(app, ["run", "smoke", "--preset", "tiny", "--config", str(CONFIG)])
    assert result.exit_code == 1 and "needs the ATS and warehouse servers" in plain(result.output)


def test_run_smoke_rejects_an_unknown_preset() -> None:
    result = runner.invoke(app, ["run", "smoke", "--preset", "huge", "--config", str(CONFIG)])
    assert result.exit_code == 2 and "choose from" in plain(result.output)
