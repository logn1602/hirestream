"""`hirestream cloud metrics` and `cloud summary` (ADR-0066), with Redshift faked, moto's S3 for
the register and the lake bucket as local files."""

import json
from collections.abc import Callable, Mapping, Sequence
from datetime import date
from pathlib import Path
from typing import Any

import boto3
import pyarrow.fs as pafs
import pytest

from hirestream import chain_runs
from hirestream.cli import app
from hirestream.cloud import aws, redshift, redshift_load
from hirestream.cloud.aws import CloudError, WarehouseDeployment
from hirestream.cloud.register import S3Register
from hirestream.transforms.common.lake import LakePaths
from hirestream.warehouse import ground_truth, metrics
from hirestream.warehouse.gold_files import FileSystemLake
from hirestream.warehouse.ground_truth import Check
from hirestream.warehouse.load import DQ_HELD
from tests.cli import cli_runner, plain
from tests.unit.cloud.conftest import DEPLOYMENT
from tests.unit.cloud.runs import write_run
from tests.unit.warehouse.dq_lake import write_attempt

runner = cli_runner()
BUCKET = DEPLOYMENT.lake_bucket
WAREHOUSE = WarehouseDeployment(BUCKET, "hirestream", "hirestream", "hirestream", "role", "secret")
DAY = date(2025, 12, 28)


class Redshift:
    """The Data API: records what it is sent, answers by the first key a query contains, and
    fails a statement containing `refuse`."""

    def __init__(self) -> None:
        self.sent: list[str] = []
        self.refuse: str | None = None
        self.answers: dict[str, list[tuple[Any, ...]]] = {
            DQ_HELD: [],
            "FROM ops.dq_results AS r": [(0, 0)],
            "FROM ops.pipeline_run_steps": [],
        }

    def _take(self, statements: Sequence[str]) -> None:
        if self.refuse and any(self.refuse in s for s in statements):
            raise CloudError("cannot start a statement: expired")
        self.sent += statements

    def run(self, sql: str) -> None:
        self._take([sql])

    def batch(self, statements: Sequence[str]) -> None:
        self._take(statements)

    def query(self, sql: str) -> list[tuple[Any, ...]]:
        self._take([sql])
        return next(rows for key, rows in self.answers.items() if key in sql)

    def inserted(self, table: str) -> str:
        (found,) = [s for s in self.sent if s.startswith(f"INSERT INTO ops.{table} ")]
        return found


@pytest.fixture
def warehouse(fake_aws: None, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Redshift:
    """Signed in, with a local lake of generator run g1 and the bucket's files in a folder of its
    name."""
    write_run(tmp_path / "lake", "g1")
    (tmp_path / BUCKET).mkdir()
    fake = Redshift()
    fs = pafs.SubTreeFileSystem(str(tmp_path), pafs.LocalFileSystem())

    def lake(session: Any, bucket: str) -> FileSystemLake:
        return FileSystemLake(LakePaths.from_root(f"s3a://{bucket}"), fs, bucket)

    monkeypatch.setenv("HIRESTREAM_LAKE_ROOT", str(tmp_path / "lake"))
    monkeypatch.delenv("HIRESTREAM_SLACK_WEBHOOK", raising=False)
    monkeypatch.setattr(aws, "session", lambda: boto3.Session(region_name="us-east-1"))
    monkeypatch.setattr(aws, "resolve_warehouse", lambda cf, serverless: WAREHOUSE)
    monkeypatch.setattr(redshift, "DataApi", lambda *args, **kwargs: fake)
    monkeypatch.setattr(redshift_load, "s3_lake", lake)
    return fake


def invoke(*args: str) -> tuple[int, str]:
    result = runner.invoke(app, ["cloud", *args])
    return result.exit_code, plain(result.output)


def test_refresh_replaces_the_views(warehouse: Redshift) -> None:
    code, out = invoke("metrics", "refresh")
    assert code == 0, out
    views = [metrics.view(p) for p in metrics.files()]
    assert f"workgroup hirestream, database hirestream, views: {len(views)}" in out
    assert all(view in out for view in views)
    warehouse.refuse = "CREATE VIEW"
    code, out = invoke("metrics", "refresh")
    assert code == 1 and "cloud metrics refresh: cannot start a statement: expired" in out


def truth(tmp_path: Path) -> None:
    content = {"preset": "dev", "ats": {}}
    (tmp_path / "lake/_runs/g1/ground_truth.json").write_text(json.dumps(content))


@pytest.mark.parametrize(("status", "code"), [("pass", 0), ("fail", 1)])
def test_the_ground_truth_is_the_local_lakes_and_the_rows_redshifts(
    warehouse: Redshift, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: Any, code: int
) -> None:
    truth(tmp_path)
    warehouse.answers["count(*)"] = [(5,)]

    def check(rows: Callable[..., Any], held: Mapping[str, Any], *_: Any) -> list[Check]:
        assert held["preset"] == "dev"
        found = rows("SELECT count(*) FROM gold.fct_interview WHERE a = %s", ("x",))
        return [Check("ht1", status, f"{found[0][0]} interviews")]

    monkeypatch.setattr(ground_truth, "check", check)
    exited, out = invoke("metrics", "check-ground-truth")
    assert exited == code, out
    assert "run_id=g1 preset=dev, workgroup hirestream" in out and "5 interviews" in out
    assert warehouse.sent == ["SELECT count(*) FROM gold.fct_interview WHERE a = 'x'"]
    assert ("cloud metrics check-ground-truth: failed: ht1" in out) == (status == "fail")


def test_a_lake_without_its_truth_asks_redshift_nothing(warehouse: Redshift) -> None:
    code, out = invoke("metrics", "check-ground-truth")
    assert code == 1 and "cloud metrics check-ground-truth: " in out and warehouse.sent == []


def test_a_ground_truth_check_redshift_cant_answer_fails(
    warehouse: Redshift, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    truth(tmp_path)
    warehouse.refuse = "SELECT"
    monkeypatch.setattr(ground_truth, "check", lambda rows, *_: rows("SELECT 1"))
    code, out = invoke("metrics", "check-ground-truth")
    assert code == 1 and "cannot start a statement: expired" in out


def register(run_id: str, day: date = DAY) -> None:
    s3: Any = boto3.client("s3", region_name="us-east-1")
    chain_runs.admit(S3Register(s3, BUCKET, "g1"), run_id, day, "bulk")


def summary(states: Mapping[str, str | None], *more: str) -> tuple[int, str]:
    base = ("summary", "--date", DAY.isoformat(), "--run-id", "r1", "--mode", "bulk")
    return invoke(*base, "--states", json.dumps(states), *more)


def silver_run(tmp_path: Path) -> None:
    """HRIS silver's live version in the bucket, with run r1's record."""
    folder = tmp_path / BUCKET / "state/bronze_manifest/hris/_v_v1"
    folder.mkdir(parents=True)
    counts = {"lines": 30, "written": 27, "collapsed": 1, "quarantined": {"CONFLICTING": 2}}
    (folder / "r1.json").write_text(json.dumps({"run_id": "r1", "counts": counts}))
    pointer = tmp_path / BUCKET / "state/current/hris.json"
    pointer.parent.mkdir(parents=True)
    pointer.write_text(json.dumps({"version": "v1"}))


def test_a_failed_run_is_published_and_alerts_once(warehouse: Redshift, tmp_path: Path) -> None:
    register("r1")
    silver_run(tmp_path)
    write_attempt(tmp_path / BUCKET, "r1", "silver", "a1", [{"check_id": "S-HR-02"}])
    warehouse.answers["FROM ops.dq_results AS r"] = [("1", "2")]
    states = {"ingest-ats": "success", "ingest-hris": "failed", "upload": "upstream_failed"}
    code, out = summary(states, "--started-at", "2026-12-27T15:00:00Z")
    assert code == 0, out
    assert "run_id=r1 date=2025-12-28 mode=bulk status=failed failed_step=ingest-hris" in out
    assert "silver hris_snapshots: 30 lines, 27 written, 1 duplicates, 2 quarantined" in out
    assert "dq: 1 warning, 2 failures (the latest attempt per gate); 1 attempt copied" in out
    assert out.count("RUN FAILED r1 for 2025-12-28 (bulk): ingest-hris failed; not run:") == 1
    run = warehouse.inserted("pipeline_runs")
    assert "'failed', 'ingest-hris', 13, 1, 1, 2, TIMESTAMPTZ '2026-12-27 15:00:00" in run
    assert "'CONFLICTING', 2" in warehouse.inserted("pipeline_run_quarantine")
    copy = next(i for i, s in enumerate(warehouse.sent) if s.startswith("COPY ops.dq_results"))
    counted = next(i for i, s in enumerate(warehouse.sent) if "ops.dq_results AS r" in s)
    assert copy < counted  # the run's own gates are in before they are counted


def test_the_rest_of_a_run_publishes_the_whole_run(warehouse: Redshift) -> None:
    register("r1")
    warehouse.answers["FROM ops.pipeline_run_steps"] = [("ingest-ats", "success")]
    code, out = summary(dict.fromkeys(("load", "dq-warehouse", "metrics"), "success"))
    assert code == 0, out
    assert "status=success" in out and "steps: 13 of 13 succeeded" in out
    assert "RUN FAILED" not in out


def test_a_refused_run_publishes_nothing(warehouse: Redshift) -> None:
    register("r1")
    register("r2", date(2025, 12, 29))
    code, out = summary({"gold": "success"})
    assert code == 1 and warehouse.sent == []
    assert "cloud summary: refused: run r1 (2025-12-28) isn't the latest run: r2" in out


def test_a_bucket_with_another_lake_gets_no_summary(warehouse: Redshift) -> None:
    s3: Any = boto3.client("s3", region_name="us-east-1")
    s3.put_object(Bucket=BUCKET, Key="_runs/tiny/manifest.json", Body=b"{}")
    code, out = summary({"gold": "success"})
    assert code == 1 and "holds generator run tiny" in out and warehouse.sent == []


def test_a_summary_redshift_wont_take_exits_1(warehouse: Redshift) -> None:
    register("r1")
    warehouse.refuse = "INSERT INTO ops.pipeline_runs"
    code, out = summary({"metrics": "success"})
    assert code == 1 and "cloud summary: cannot start a statement: expired" in out
    assert "published" not in out


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (("--states", "{"), "not JSON"),
        (("--states", '{"publish": "success"}'), "no step publish in the run's chain"),
        (("--states", "{}", "--mode", "weekly"), "choose from incremental, bulk"),
        (("--states", "{}", "--started-at", "noon"), "not an ISO-8601 time"),
        (("--states", "{}", "--date", "28/12/2025"), "not a YYYY-MM-DD date"),
        (("--states", "{}", "--run-id", "../r1"), "letters, digits"),
    ],
)
def test_summary_refuses_bad_options_before_signing_in(
    warehouse: Redshift, monkeypatch: pytest.MonkeyPatch, args: tuple[str, ...], message: str
) -> None:
    def unwanted() -> None:
        raise AssertionError("signed in")

    monkeypatch.setattr(aws, "session", unwanted)
    code, out = invoke("summary", "--date", "2025-12-28", "--run-id", "r1", *args)
    assert code == 2 and message in out


@pytest.mark.parametrize("command", [("metrics", "refresh"), ("metrics", "check-ground-truth")])
def test_without_the_stack_the_command_says_so(
    warehouse: Redshift,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    command: tuple[str, ...],
) -> None:
    truth(tmp_path)

    def missing(*_: Any) -> WarehouseDeployment:
        raise CloudError("HirestreamWarehouse is not deployed")

    monkeypatch.setattr(aws, "resolve_warehouse", missing)
    code, out = invoke(*command)
    assert code == 1 and f"cloud {' '.join(command)}: HirestreamWarehouse is not deployed" in out
