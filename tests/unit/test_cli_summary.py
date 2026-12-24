"""`hirestream run summary`'s arguments (ADR-0048); publishing runs against Postgres in
tests/integration/test_run_summary.py."""

from datetime import date
from pathlib import Path

import pytest

from hirestream import chain_runs
from hirestream.cli import app
from tests.cli import cli_runner, plain

runner = cli_runner()
BASE = ["run", "summary", "--date", "2025-03-31", "--run-id", "r1"]


@pytest.fixture(autouse=True)
def lake(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("HIRESTREAM_LAKE_ROOT", str(tmp_path))
    for key in ("HIRESTREAM_WAREHOUSE_DSN", "WAREHOUSE_DB_NAME", "WAREHOUSE_DB_USER"):
        monkeypatch.delenv(key, raising=False)
    return tmp_path


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--states", "{"], "not JSON"),
        (["--states", "[]"], "want an object of step names to states"),
        (["--states", '{"gold": 1}'], "want an object of step names to states"),
        (["--states", '{"gold-facts": "success"}'], "no step gold-facts in the run's chain"),
        (["--states", "{}", "--mode", "weekly"], "choose from incremental, bulk"),
        (["--states", "{}", "--started-at", "noon"], "not an ISO-8601 time"),
    ],
)
def test_run_summary_refuses_states_that_dont_fit_the_chain(args: list[str], message: str) -> None:
    result = runner.invoke(app, [*BASE, *args])
    assert result.exit_code == 2 and message in plain(result.output)


def test_run_summary_needs_the_warehouse() -> None:
    result = runner.invoke(app, [*BASE, "--states", '{"gold": "success", "load": null}'])
    assert result.exit_code == 1 and "run summary: no warehouse configured" in plain(result.output)


def test_a_refused_runs_summary_publishes_nothing_and_alerts_once(
    lake: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The teardown of T3.6's refused clear (ADR-0054): the warehouse keeps the summary of what
    the run wrote, so nothing connects to it."""
    (lake / "_runs" / "g1").mkdir(parents=True)
    (lake / "_runs" / "g1" / "manifest.json").write_text("{}")
    chain_runs.admit(chain_runs.LocalRegister(lake), "r1", date(2025, 3, 31), "incremental")
    chain_runs.admit(chain_runs.LocalRegister(lake), "r2", date(2025, 4, 1), "incremental")
    monkeypatch.setenv("HIRESTREAM_WAREHOUSE_DSN", "dbname=unused")
    monkeypatch.delenv("HIRESTREAM_SLACK_WEBHOOK", raising=False)

    def no_warehouse(*args: object, **kwargs: object) -> None:
        raise AssertionError("a refused run's summary connected to the warehouse")

    monkeypatch.setattr("psycopg.connect", no_warehouse)
    result = runner.invoke(app, [*BASE, "--states", '{"ingest-ats": "failed"}'])
    assert result.exit_code == 0, result.output
    out = plain(result.output)
    assert (
        "run summary: refused: run r1 (2025-03-31) isn't the latest run: r2 (2025-04-01) "
        "started after it" in out
    )
    assert out.count("RUN REFUSED r1 for 2025-03-31 (incremental)") == 1
    assert "nothing published" in out and "published: ops.pipeline_runs" not in out
