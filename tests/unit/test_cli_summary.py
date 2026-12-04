"""`hirestream run summary`'s arguments (ADR-0048); publishing runs against Postgres in
tests/integration/test_run_summary.py."""

from pathlib import Path

import pytest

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
