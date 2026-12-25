"""`hirestream cloud pipeline` (ADR-0064), with its steps faked and moto's S3 for the register:
what it runs, with what environment, and what stops it before anything bills."""

import json
from collections.abc import Mapping
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import boto3
import pytest

from hirestream.cli import app
from hirestream.cloud import aws
from hirestream.cloud.aws import CloudError, WarehouseDeployment
from hirestream.pipeline import Step
from tests.cli import cli_runner, plain
from tests.unit.cloud.conftest import DEPLOYMENT
from tests.unit.cloud.runs import write_run

runner = cli_runner()
BUCKET = DEPLOYMENT.lake_bucket
WAREHOUSE = WarehouseDeployment(BUCKET, "hirestream", "hirestream", "hirestream", "role", "secret")
CHAIN = [
    "ingest-ats", "ingest-hris", "upload", "silver-scheduling", "silver-jobboard", "silver-ats",
    "silver-hris", "dq-silver", "gold", "dq-gold", "load", "dq-warehouse", "metrics",
]  # fmt: skip


class Steps:
    """The step runner: records each step and its environment; `fail` exits 1, `stop` is Ctrl-C."""

    def __init__(self, fail: str | None = None, stop: str | None = None) -> None:
        self.fail, self.stop = fail, stop
        self.ran: list[str] = []
        self.args: list[tuple[str, ...]] = []
        self.envs: list[Mapping[str, str]] = []

    def __call__(self, step: Step, env: Mapping[str, str]) -> tuple[int, float | None]:
        self.ran.append(step.name)
        self.args.append(step.args)
        self.envs.append(env)
        if step.name == self.stop:
            raise KeyboardInterrupt
        return (1 if step.name == self.fail else 0), None


@pytest.fixture
def steps(fake_aws: None, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Steps:
    """The command with a local lake that ends on 2025-12-28 (three days held back), the stacks
    found, and every step faked."""
    write_run(tmp_path / "lake", "g1")
    monkeypatch.setenv("HIRESTREAM_LAKE_ROOT", str(tmp_path / "lake"))
    monkeypatch.setattr(aws, "session", lambda: boto3.Session(region_name="us-east-1"))
    monkeypatch.setattr(aws, "resolve", lambda client: DEPLOYMENT)
    monkeypatch.setattr(aws, "resolve_warehouse", lambda cf, serverless: WAREHOUSE)
    return use(monkeypatch, Steps())


def use(monkeypatch: pytest.MonkeyPatch, steps: Steps) -> Steps:
    monkeypatch.setattr("hirestream.pipeline.execute", steps)
    return steps


def invoke(*args: str) -> tuple[int, str]:
    result = runner.invoke(app, ["cloud", "pipeline", *args])
    return result.exit_code, plain(result.output)


def summarized(steps: Steps) -> dict[str, str]:
    """The options of the summary the run ended with."""
    assert steps.ran[-1] == "summary" and steps.args[-1][:2] == ("cloud", "summary")
    options = steps.args[-1][2:]
    return dict(zip(options[::2], options[1::2], strict=True))


def registered() -> list[str]:
    s3: Any = boto3.client("s3", region_name="us-east-1")
    return [o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET).get("Contents", [])]


def test_it_runs_the_chain_for_the_local_lakes_last_day(
    steps: Steps, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HIRESTREAM_ENV", "cloud")
    code, out = invoke("--mode", "bulk", "--run-id", "p1", "--flex")
    assert code == 0, out
    assert steps.ran == [*CHAIN, "summary"]
    summary = summarized(steps)
    assert json.loads(summary["--states"]) == dict.fromkeys(CHAIN, "success")
    assert (summary["--date"], summary["--mode"], summary["--run-id"]) == (
        "2025-12-28",
        "bulk",
        "p1",
    )
    assert steps.args[2] == ("cloud", "upload", "--lake", str(tmp_path / "lake"))
    assert "run_id=p1 date=2025-12-28 as_of=2025-12-29T00:00:00Z mode=bulk" in out
    assert "then the run's summary, whatever happened: hirestream cloud summary" in out
    assert (
        "into s3://hirestream-lake-test, application 00app, workgroup hirestream run register: "
        "p1 for 2025-12-28, registered (1 on generator run g1)" in out
    )
    assert "== gold: hirestream cloud submit gold --mode full" in out and "== load: ok in" in out
    assert registered() == ["state/chain_runs/g1/p1.json"]
    for env in steps.envs:  # the extract writes the local lake, whatever the shell says
        assert env["HIRESTREAM_ENV"] == "local"
        assert env["HIRESTREAM_LAKE_ROOT"] == str(tmp_path / "lake")


def test_a_failed_step_stops_it_and_says_how_to_go_on(
    steps: Steps, monkeypatch: pytest.MonkeyPatch
) -> None:
    failing = use(monkeypatch, Steps(fail="gold"))
    code, out = invoke("--run-id", "p1", "--flex")
    assert code == 1 and failing.ran == [*CHAIN[:9], "summary"]
    summary = summarized(failing)
    assert json.loads(summary["--states"]) == {
        **dict.fromkeys(CHAIN[:8], "success"),
        "gold": "failed",
        **dict.fromkeys(CHAIN[9:], "upstream_failed"),
    }
    rest = "cloud pipeline --date 2025-12-28 --mode incremental --run-id p1 --flex --from gold"
    left = "dq-gold, load, dq-warehouse, metrics"
    assert f"cloud pipeline: gold failed; not run: {left}. Once it is fixed" in out
    assert f"`hirestream {rest}` runs the rest" in out
    resumed = use(monkeypatch, Steps())
    code, out = invoke(*rest.split()[2:])
    assert code == 0 and resumed.ran == [*CHAIN[8:], "summary"]
    rest_of = summarized(resumed)  # the steps this try ran, in a run that started with the first
    assert json.loads(rest_of["--states"]) == dict.fromkeys(CHAIN[8:], "success")
    s3: Any = boto3.client("s3", region_name="us-east-1")
    record = json.loads(s3.get_object(Bucket=BUCKET, Key=registered()[0])["Body"].read())
    started = datetime.fromisoformat(record["registered_at"])
    assert datetime.fromisoformat(rest_of["--started-at"]) == started
    assert "p1 for 2025-12-28, the latest run (1 on generator run g1)" in out


def test_an_interrupted_run_says_how_to_go_on(
    steps: Steps, monkeypatch: pytest.MonkeyPatch
) -> None:
    stopped = use(monkeypatch, Steps(stop="silver-ats"))
    code, out = invoke("--run-id", "p1")
    assert code == 130 and stopped.ran[-1] == "silver-ats"  # no summary: Ctrl-C means stop
    assert "interrupted in silver-ats" in out and "--from silver-ats` runs the rest" in out


def test_a_summary_that_isnt_published_fails_the_run_and_says_how_to(
    steps: Steps, monkeypatch: pytest.MonkeyPatch
) -> None:
    use(monkeypatch, Steps(fail="summary"))
    code, out = invoke("--run-id", "p1")
    assert code == 1 and "runs the rest" not in out
    command = "`hirestream cloud summary --date 2025-12-28 --mode incremental --run-id p1 --states"
    assert f"cloud pipeline: the run's summary wasn't published. {command} '{{" in out
    use(monkeypatch, Steps(stop="summary"))
    code, out = invoke("--run-id", "p1")
    assert code == 130 and f"cloud pipeline: interrupted in the summary. {command}" in out


def test_a_run_behind_a_later_one_runs_nothing(steps: Steps) -> None:
    assert invoke("--run-id", "p1")[0] == 0
    assert invoke("--run-id", "p2", "--date", "2025-12-29")[0] == 0
    before = registered()
    steps.ran.clear()
    code, out = invoke("--run-id", "p1")
    assert code == 1 and steps.ran == [] and registered() == before
    assert "cloud pipeline: refused: run p1 (2025-12-28) isn't the latest run: p2" in out


def test_a_bucket_with_another_lake_runs_nothing(steps: Steps) -> None:
    s3: Any = boto3.client("s3", region_name="us-east-1")
    s3.put_object(Bucket=BUCKET, Key="_runs/tiny/manifest.json", Body=b"{}")
    code, out = invoke()
    assert code == 1 and steps.ran == []
    assert "holds generator run tiny, and the local lake g1" in out


def test_a_missing_warehouse_stops_it_before_emr_bills(
    steps: Steps, monkeypatch: pytest.MonkeyPatch
) -> None:
    def missing(*_: Any) -> WarehouseDeployment:
        raise CloudError("HirestreamWarehouse is not deployed")

    monkeypatch.setattr(aws, "resolve_warehouse", missing)
    code, out = invoke()
    assert code == 1 and steps.ran == [] and registered() == []
    assert "cloud pipeline: HirestreamWarehouse is not deployed" in out


def test_a_dry_run_prints_the_commands_and_calls_nothing(
    steps: Steps, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unwanted() -> None:
        raise AssertionError("a dry run signed in")

    monkeypatch.setattr(aws, "session", unwanted)
    code, out = invoke("--dry-run", "--run-id", "p1")
    assert code == 0 and steps.ran == []
    assert "silver-hris: hirestream cloud submit silver --source hris --mode incremental" in out


def test_a_day_that_went_through_kinesis_is_listed_by_its_arrival(
    steps: Steps, tmp_path: Path
) -> None:
    arrived = datetime(2026, 12, 27, 15, 42, 10, tzinfo=UTC)
    day = date(2025, 12, 29)
    write_run(tmp_path / "lake", "g1", landed_through=day, arrived_by={day: arrived})
    code, _ = invoke()
    assert code == 0
    listed = [a[a.index("--arrived-by") + 1] for a in steps.args if "--arrived-by" in a]
    assert listed == ["2026-12-27T15:42:10Z"] * 2  # scheduling and the job board


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--mode", "weekly"], "choose from incremental, bulk"),
        (["--date", "28/12/2025"], "not a YYYY-MM-DD date"),
        (["--from", "gold"], "the rest of a run needs its id"),
        (["--from", "summary", "--run-id", "p1"], "no step 'summary': choose from"),
        (["--run-id", "p1/../p2"], "letters, digits"),
    ],
)
def test_it_rejects_bad_arguments(steps: Steps, args: list[str], message: str) -> None:
    code, out = invoke(*args)
    assert code == 2 and message in out and steps.ran == []


def test_it_needs_a_local_lake_with_one_generator_run(
    steps: Steps, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HIRESTREAM_LAKE_ROOT", str(tmp_path / "empty"))
    code, out = invoke()
    assert code == 2 and "pass --date" in out
    code, out = invoke("--date", "2025-12-28")
    assert code == 1 and "holds none" in out
    monkeypatch.setenv("HIRESTREAM_LAKE_ROOT", "s3a://bucket/lake")
    code, out = invoke()
    assert code == 1 and "needs a local lake, not s3a://bucket" in out
    assert steps.ran == []
