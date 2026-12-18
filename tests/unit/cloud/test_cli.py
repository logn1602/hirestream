"""`hirestream cloud`'s commands, wired to fakes: what each sends, prints and exits with. The
calls themselves are tested beside their modules."""

import re
from pathlib import Path
from typing import Any

import boto3
import pytest

from hirestream.cli import app
from hirestream.cloud import aws, emr
from hirestream.cloud.emr import JobRun
from hirestream.cloud.jobspec import JobSpec
from tests.cli import cli_runner, plain
from tests.pii import TEST_KEY, TEST_SALT
from tests.unit.cloud.conftest import DEPLOYMENT

runner = cli_runner()
BILLED = {"vCPUHour": 0.123, "memoryGBHour": 0.5, "storageGBHour": 0.0}


class FakeSession:
    def client(self, name: str) -> str:
        return f"{name} client"


@pytest.fixture
def submitted(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """`cloud submit` with the stacks found and EMR replaced: each run's arguments, and a run
    that succeeds unless its spec's run id says otherwise."""
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(aws, "session", lambda: FakeSession())
    monkeypatch.setattr(aws, "resolve", lambda client: DEPLOYMENT)

    def run(s3: str, client: str, deployment: Any, spec: JobSpec, *args: Any, **kw: Any) -> JobRun:
        calls.append({"s3": s3, "emr": client, "spec": spec, "args": args, "kw": kw})
        state = "FAILED" if spec.run_id == "fails" else "SUCCESS"
        details = "Job failed" if state == "FAILED" else ""
        out, err = "driver says hi\n", "driver warns\n"
        return JobRun("jr1", state, details, out, err, BILLED, kw.get("flex", False))

    monkeypatch.setattr(emr, "run", run)
    return calls


def test_submit_silver_sends_a_spec_that_names_the_salt(
    submitted: list[dict[str, Any]],
) -> None:
    args = ["cloud", "submit", "silver", "--source", "ats", "--as-of", "2025-03-03T00:00:00Z"]
    result = runner.invoke(app, args)
    assert result.exit_code == 0, result.output
    (call,) = submitted
    spec: JobSpec = call["spec"]
    assert (call["s3"], call["emr"]) == ("s3 client", "emr-serverless client")
    assert spec.job == "silver" and spec.name == "silver-ats"
    assert dict(spec.args) == {"source": "ats", "mode": "incremental", "window_hours": 48}
    assert spec.lake_root == "s3a://hirestream-lake-test"
    assert spec.as_of == "2025-03-03T00:00:00Z"
    assert spec.shuffle_partitions == 32
    assert spec.pii_salt_parameter == "/hirestream/pii-salt"
    assert re.fullmatch(r"[0-9]{8}T[0-9]{6}Z-silver-ats-[0-9a-f]{4}", spec.run_id)
    package, sizing = call["args"]
    assert package.name.startswith("hirestream-") and sizing == emr.Sizing(2, "7g", 4, "14g", 2, 60)
    out = plain(result.output)
    assert "on EMR Serverless application 00app as role hirestream-pipeline-emr" in out
    assert "driver 2 vCPU 7g, up to 2 executors of 4 vCPU 14g; EMR stops it after 60 min" in out
    assert "driver says hi" in out and "driver warns" in out
    assert "job run jr1: SUCCESS; billed 0.123 vCPU-hours, 0.500 GB-hours" in out
    assert TEST_SALT not in result.output


def test_jobs_run_standard_unless_flex_is_asked_for(submitted: list[dict[str, Any]]) -> None:
    result = runner.invoke(app, ["cloud", "submit", "gold"])
    assert result.exit_code == 0, result.output
    assert submitted[0]["kw"]["flex"] is False
    assert "Flex" not in plain(result.output)
    result = runner.invoke(app, ["cloud", "submit", "silver", "--source", "jobboard", "--flex"])
    assert result.exit_code == 0, result.output
    assert submitted[1]["kw"]["flex"] is True
    out = plain(result.output)
    assert "up to 2 executors of 4 vCPU 14g on Flex capacity" in out
    assert "job run jr1: SUCCESS, executors on Flex; billed" in out


def test_flex_needs_executors_of_4_vcpu(
    submitted: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    from hirestream.cloud import cli
    from hirestream.config import EmrConfig, load_pipeline_config

    small = EmrConfig(executor_cores=2, executor_memory="7g")
    config = load_pipeline_config("cloud", environ={"HIRESTREAM_LAKE_ROOT": "s3a://b"})
    monkeypatch.setattr(cli, "_cloud_config", lambda deployment: (config, small))
    result = runner.invoke(app, ["cloud", "submit", "gold", "--flex"])
    assert result.exit_code == 2
    assert "Flex executors need 4 vCPU or more; cloud.yaml gives 2" in plain(result.output)
    assert submitted == []


def test_submit_check_sends_a_check_with_no_arguments(submitted: list[dict[str, Any]]) -> None:
    result = runner.invoke(app, ["cloud", "submit", "check", "--run-id", "check-1"])
    assert result.exit_code == 0, result.output
    spec: JobSpec = submitted[0]["spec"]
    assert (spec.job, spec.name, spec.run_id, dict(spec.args)) == ("check", "check", "check-1", {})
    assert spec.pii_salt_parameter is None


def test_a_stream_source_needs_no_salt(submitted: list[dict[str, Any]]) -> None:
    result = runner.invoke(app, ["cloud", "submit", "silver", "--source", "jobboard"])
    assert result.exit_code == 0, result.output
    assert submitted[0]["spec"].pii_salt_parameter is None


def test_a_failed_run_exits_1(submitted: list[dict[str, Any]]) -> None:
    args = ["cloud", "submit", "gold", "--tables", "dim_date", "--run-id", "fails"]
    result = runner.invoke(app, args)
    assert result.exit_code == 1
    assert "job run jr1: FAILED (Job failed); billed" in plain(result.output)
    spec: JobSpec = submitted[0]["spec"]
    assert dict(spec.args) == {
        "tables": ["dim_date"],
        "mode": "incremental",
        "reprocess_days": 7,
        "interviewer_soft_cap": 4,
    }


def test_submit_dq_sends_the_gates_checks(submitted: list[dict[str, Any]]) -> None:
    args = ["cloud", "submit", "dq", "--layer", "gold", "--checks", "G-EMP-01, G-APP-01"]
    result = runner.invoke(app, [*args, "--run-id", "run-7"])
    assert result.exit_code == 0, result.output
    spec: JobSpec = submitted[0]["spec"]
    assert (spec.name, spec.run_id) == ("dq-gold", "run-7")
    assert [c["id"] for c in spec.args["checks"]] == ["G-EMP-01", "G-APP-01"]
    assert JobSpec.from_json(spec.to_json()) == spec  # the checks survive JSON


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["silver", "--source", "crm"], "choose from scheduling, jobboard, ats, hris"),
        (["silver", "--source", "ats", "--mode", "full"], "choose from incremental, bulk"),
        (["silver", "--source", "ats", "--as-of", "soon"], "not an ISO-8601 time"),
        (["gold", "--tables", "dim_colour"], "no such gold table: dim_colour"),
        (["dq", "--layer", "warehouse"], "choose from silver, gold"),
        (["dq", "--layer", "gold", "--checks", "S-JB-01"], "no gold check S-JB-01"),
    ],
)
def test_bad_options_are_refused_before_anything_is_sent(
    submitted: list[dict[str, Any]], args: list[str], message: str
) -> None:
    result = runner.invoke(app, ["cloud", "submit", *args])
    assert result.exit_code == 2 and message in plain(result.output)
    assert submitted == []


def test_without_a_profile_nothing_is_sent(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    result = runner.invoke(app, ["cloud", "submit", "silver", "--source", "jobboard"])
    assert result.exit_code == 1
    assert "cloud: AWS_PROFILE is not set" in plain(result.output)


@pytest.fixture
def moto_session(fake_aws: None, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(aws, "session", lambda: boto3.Session(region_name="us-east-1"))
    monkeypatch.setattr(aws, "resolve", lambda client: DEPLOYMENT)


def test_upload_says_what_it_would_send_then_sends_it(moto_session: None, tmp_path: Path) -> None:
    landed = tmp_path / "bronze" / "hris" / "snapshot_date=2025-03-01" / "e.csv.gz"
    landed.parent.mkdir(parents=True)
    landed.write_bytes(b"x" * 2048)
    args = ["cloud", "upload", "--lake", str(tmp_path)]
    dry = plain(runner.invoke(app, [*args, "--dry-run"]).output)
    assert "1 new, 0 different, 0 already there; 1 file, 0.0 MiB to send" in dry
    assert "would send bronze/hris/snapshot_date=2025-03-01/e.csv.gz" in dry
    result = runner.invoke(app, args)
    assert result.exit_code == 0, result.output
    assert "cloud upload: sent 1 file" in plain(result.output)
    again = plain(runner.invoke(app, args).output)
    assert "0 new, 0 different, 1 already there" in again


def test_put_salt_never_prints_the_salt(
    moto_session: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HIRESTREAM_PII_SALT", TEST_SALT)
    first = runner.invoke(app, ["cloud", "put-salt"])
    assert first.exit_code == 0, first.output
    fingerprint = TEST_KEY.fingerprint
    expected = f"cloud put-salt: /hirestream/pii-salt created (salt fingerprint {fingerprint})"
    assert plain(first.output) == expected
    second = runner.invoke(app, ["cloud", "put-salt"])
    assert "/hirestream/pii-salt unchanged" in plain(second.output)
    monkeypatch.setenv("HIRESTREAM_PII_SALT", "another-test-salt-0123456789abcdefgh")
    third = runner.invoke(app, ["cloud", "put-salt"])
    assert third.exit_code == 1 and "holds another salt" in plain(third.output)
    for result in (first, second, third):
        assert TEST_SALT not in result.output and "another-test-salt" not in result.output


def test_put_salt_needs_the_salt(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HIRESTREAM_PII_SALT", raising=False)
    result = runner.invoke(app, ["cloud", "put-salt"])
    assert result.exit_code == 2 and "HIRESTREAM_PII_SALT is not set" in plain(result.output)
