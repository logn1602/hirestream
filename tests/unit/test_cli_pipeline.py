"""`hirestream run pipeline` (ADR-0037), with the steps faked: what it runs, in what order,
and how it stops. The e2e test runs it for real (tests/e2e)."""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path

import pytest

from hirestream.cli import app
from hirestream.config import PipelineConfig
from hirestream.pipeline import Step
from tests.cli import cli_runner, plain

runner = cli_runner()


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
    assert [s.name for s in steps.ran][:2] == ["ingest-ats", "silver-scheduling"]
    assert len(steps.ran) == 11 and steps.ran[-1].name == "metrics"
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
    assert "-pipeline-" in run_id and all(run_id in s.args for s in steps.ran[:-1])


def test_run_pipeline_stops_at_a_failed_gate(lake: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    steps = Steps(fail="dq-silver")
    monkeypatch.setattr("hirestream.pipeline.execute", steps)
    result = runner.invoke(app, ["run", "pipeline", "--run-id", "p2"])
    assert result.exit_code == 1
    assert steps.ran[-1].name == "dq-silver" and len(steps.ran) == 6
    out = plain(result.output)
    assert "== dq-silver: failed (exit 1)" in out
    assert "run pipeline: dq-silver failed; not run: gold, dq-gold, load" in out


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
