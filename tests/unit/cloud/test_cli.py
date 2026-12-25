"""`hirestream cloud`'s commands, wired to fakes: what each sends, prints and exits with. The
calls themselves are tested beside their modules."""

import re
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import boto3
import pytest

from hirestream.cli import app
from hirestream.cloud import aws, emr, redshift_load, redshift_ops
from hirestream.cloud.aws import CloudError
from hirestream.cloud.emr import JobRun
from hirestream.cloud.jobspec import JobSpec
from hirestream.transforms import gold
from hirestream.warehouse.load import LoadError, Run, TableLoad
from tests.cli import cli_runner, plain
from tests.pii import TEST_KEY, TEST_SALT
from tests.unit.cloud.conftest import DEPLOYMENT
from tests.unit.cloud.runs import write_run
from tests.unit.warehouse.gold_lake import write_gold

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


def test_a_stream_source_can_list_by_arrival(submitted: list[dict[str, Any]]) -> None:
    args = ["cloud", "submit", "silver", "--as-of", "2025-12-30T00:00:00Z", "--arrived-by"]
    result = runner.invoke(app, [*args, "2026-12-27T15:42:10Z", "--source", "jobboard"])
    assert result.exit_code == 0, result.output
    spec: JobSpec = submitted[0]["spec"]
    assert spec.as_of == "2025-12-30T00:00:00Z"
    assert spec.args["arrived_by"] == "2026-12-27T15:42:10Z"
    for bad, message in [
        (["2026-12-27T15:42:10Z", "--source", "ats"], "only an incremental scheduling or jobboard"),
        (["2026-12-27T15:42:10Z", "--source", "jobboard", "--mode", "bulk"], "only an incremental"),
        (["yesterday", "--source", "jobboard"], "not an ISO-8601 time"),
    ]:
        refused = runner.invoke(app, [*args, *bad])
        assert refused.exit_code == 2 and message in plain(refused.output)
    assert len(submitted) == 1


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


WAREHOUSE = aws.WarehouseDeployment(
    lake_bucket="hirestream-lake-test",
    workgroup="hirestream",
    namespace="hirestream",
    database="hirestream",
    copy_role_arn="arn:aws:iam::000000000000:role/copy",
    secret_arn="arn:aws:secretsmanager:us-east-1:000000000000:secret:redshift!hirestream-x",
)


@pytest.fixture
def counted(submitted: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """`cloud submit dq --layer warehouse` with Redshift replaced: what it was asked, in order,
    beside EMR's run."""
    asked: list[str] = []
    ran = emr.run

    def run(*args: Any, **kw: Any) -> JobRun:
        asked.append("job")
        return ran(*args, **kw)

    def counts(api: Any, names: Any) -> dict[str, int]:
        asked.append("counts")
        return {name: 7 for name in names}

    def copy(api: Any, s3: Any, lake: Any, run_id: str, target: Any) -> int:
        asked.append(f"copy {run_id} to {target.lake_bucket} from {lake}")
        return 1

    def lake(session: Any, bucket: str) -> str:
        asked.append("open the lake")
        return f"lake {bucket}"

    monkeypatch.setattr(emr, "run", run)
    monkeypatch.setattr(aws, "resolve_warehouse", lambda cf, serverless: WAREHOUSE)
    monkeypatch.setattr(redshift_load, "s3_lake", lake)
    monkeypatch.setattr(redshift_ops, "table_counts", counts)
    monkeypatch.setattr(redshift_load, "load_dq_results", copy)
    return asked


def test_the_warehouse_gate_takes_redshifts_counts_and_copies_its_results(
    submitted: list[dict[str, Any]], counted: list[str]
) -> None:
    args = ["cloud", "submit", "dq", "--layer", "warehouse", "--run-id"]
    result = runner.invoke(app, [*args, "run-7"])
    assert result.exit_code == 0, result.output
    copied = "copy run-7 to hirestream-lake-test from lake hirestream-lake-test"
    # The lake keeps the credentials it is opened with, so it is opened after the job's minutes.
    assert counted == ["counts", "job", "open the lake", copied]
    spec: JobSpec = submitted[0]["spec"]
    assert spec.name == "dq-warehouse" and [c["id"] for c in spec.args["checks"]] == ["X-04"]
    assert spec.args["counts"] == dict.fromkeys(gold.TABLES, 7)
    out = plain(result.output)
    assert "counted 10 gold tables in workgroup hirestream, database hirestream" in out
    assert "dq results: 1 attempt copied to the warehouse" in out and "secret" not in out
    counted.clear()
    result = runner.invoke(app, [*args, "fails"])  # a gate that blocked is copied too
    assert result.exit_code == 1 and counted[-1].startswith("copy fails ")


def test_results_that_cant_be_copied_fail_the_gates_step(
    counted: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(*args: Any) -> int:
        raise CloudError("cannot start a statement: expired")

    monkeypatch.setattr(redshift_load, "load_dq_results", refuse)
    result = runner.invoke(app, ["cloud", "submit", "dq", "--layer", "warehouse"])
    assert result.exit_code == 1 and counted == ["counts", "job", "open the lake"]
    assert "the results stay in the lake, not copied to the warehouse: cannot start" in plain(
        result.output
    )


def test_a_warehouse_that_cant_be_counted_starts_no_job(
    counted: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(*args: Any) -> dict[str, int]:
        raise CloudError("cannot start a statement: expired")

    monkeypatch.setattr(redshift_ops, "table_counts", refuse)
    result = runner.invoke(app, ["cloud", "submit", "dq", "--layer", "warehouse"])
    assert result.exit_code == 1 and counted == []
    assert "cannot count the warehouse's tables: cannot start a statement" in plain(result.output)


def test_the_other_gates_leave_redshift_alone(
    submitted: list[dict[str, Any]], counted: list[str]
) -> None:
    result = runner.invoke(app, ["cloud", "submit", "dq", "--layer", "gold"])
    assert result.exit_code == 0 and counted == ["job"]
    assert "counts" not in submitted[0]["spec"].args


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["silver", "--source", "crm"], "choose from scheduling, jobboard, ats, hris"),
        (["silver", "--source", "ats", "--mode", "full"], "choose from incremental, bulk"),
        (["silver", "--source", "ats", "--as-of", "soon"], "not an ISO-8601 time"),
        (["gold", "--tables", "dim_colour"], "no such gold table: dim_colour"),
        (["dq", "--layer", "bronze"], "choose from silver, gold, warehouse"),
        (["dq", "--layer", "gold", "--run-id", "../up"], "letters, digits"),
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
    lake = {"LakeBucketName": DEPLOYMENT.lake_bucket}
    monkeypatch.setattr(aws, "stack_outputs", lambda client, stack: lake)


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


def test_upload_says_which_stream_parts_stay(moto_session: None, tmp_path: Path) -> None:
    part = tmp_path / "bronze/jobboard/yyyy=2025/mm=12/dd=29/hh=03/a.jsonl.gz"
    part.parent.mkdir(parents=True)
    part.write_bytes(b"lines")
    write_run(tmp_path, "g1")  # doesn't list it: its day hasn't landed
    out = plain(runner.invoke(app, ["cloud", "upload", "--lake", str(tmp_path)]).output)
    assert "1 stream part(s) stay here" in out and "sent 1 file" in out
    write_run(tmp_path, "g1", landed_through=date(2025, 12, 29))
    out = plain(runner.invoke(app, ["cloud", "upload", "--lake", str(tmp_path)]).output)
    assert "0 new, 1 updated run record(s), 0 different" in out and "sent 1 file" in out


def test_upload_gold_sends_the_live_versions_then_their_pointers(
    moto_session: None, tmp_path: Path
) -> None:
    write_gold(tmp_path, "dim_source_channel", "v1", [{"channel_key": 1}])
    write_gold(tmp_path, "dim_source_channel", "v0", [{"channel_key": 1}])  # live: v0
    args = ["cloud", "upload", "--lake", str(tmp_path), "--gold"]
    dry = plain(runner.invoke(app, [*args, "--dry-run"]).output)
    assert "live gold to s3://hirestream-lake-test: 2 new, 0 different, 0 already there" in dry
    assert "would send gold/dim_source_channel/_v_v0/part-0.parquet" in dry
    assert "would send state/current/gold/dim_source_channel.json" in dry
    assert "_v_v1" not in dry  # not live: not sent
    result = runner.invoke(app, args)
    assert result.exit_code == 0, result.output
    assert plain(result.output).index("gold/dim_source_channel/_v_v0/: done") < plain(
        result.output
    ).index("state/current/gold/: done")


def test_upload_gold_needs_a_built_table(moto_session: None, tmp_path: Path) -> None:
    result = runner.invoke(app, ["cloud", "upload", "--lake", str(tmp_path), "--gold"])
    assert result.exit_code == 1
    assert "no gold table in" in plain(result.output)


@pytest.fixture
def loaded(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """`cloud load` with the warehouse found and the load replaced: each load's arguments."""
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(aws, "session", lambda: FakeSession())
    monkeypatch.setattr(aws, "resolve_warehouse", lambda cf, serverless: WAREHOUSE)
    monkeypatch.setattr(redshift_load, "s3_lake", lambda session, bucket: f"lake {bucket}")

    def load(api: Any, s3: Any, lake: Any, tables: Any, run_id: str, target: Any, **kw: Any) -> Run:
        calls.append({"api": api, "s3": s3, "lake": lake, "tables": tables, "target": target})
        calls[-1].update(run_id=run_id, **kw)
        if run_id == "fails":
            raise LoadError("gold.dim_date: staging.dim_date does not match its Parquet: x")
        when = datetime(2025, 3, 2, tzinfo=UTC)
        rows = (
            TableLoad("dim_date", "v1", "merge", "loaded", 1, 0, 3, 3),
            TableLoad("fct_jobboard_event", "v1", "partitions", "unchanged", 0, 0, 0, 5),
        )
        return Run(run_id, rows, when, dq_attempts=2)

    monkeypatch.setattr(redshift_load, "load", load)
    return calls


def test_load_says_what_it_loads_then_reports_each_table(loaded: list[dict[str, Any]]) -> None:
    result = runner.invoke(
        app, ["cloud", "load", "--tables", "fct_jobboard_event,dim_date", "--run-id", "r1"]
    )
    assert result.exit_code == 0, result.output
    out = plain(result.output)
    assert (
        "cloud load: 2 gold tables from s3://hirestream-lake-test into workgroup hirestream, "
        "database hirestream, run r1" in out
    )
    assert "dim_date: merged, 3 rows (version v1) · verified" in out
    assert "fct_jobboard_event: unchanged, 5 rows (version v1)" in out
    assert "dq results: 2 attempts copied to the warehouse" in out
    (call,) = loaded
    assert call["tables"] == ["dim_date", "fct_jobboard_event"]  # gold's order
    assert call["lake"] == "lake hirestream-lake-test"
    assert call["target"] == redshift_load.Target("hirestream-lake-test", WAREHOUSE.copy_role_arn)
    assert call["full"] is False and call["s3"] == "s3 client"
    assert "secret" not in out  # the secret's ARN holds the account id
    assert runner.invoke(app, ["cloud", "load", "--full"]).exit_code == 0
    assert loaded[-1]["full"] is True and re.fullmatch(
        r"\d{8}T\d{6}Z-load-[0-9a-f]{4}", loaded[-1]["run_id"]
    )


def test_a_failed_load_exits_1(loaded: list[dict[str, Any]]) -> None:
    result = runner.invoke(app, ["cloud", "load", "--run-id", "fails"])
    assert result.exit_code == 1
    assert "cloud load: gold.dim_date: staging.dim_date does not match its Parquet" in plain(
        result.output
    )


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--tables", "dim_colour"], "no such gold table: dim_colour"),
        (["--run-id", "../up"], "letters, digits"),
        (["--run-id", "it's"], "letters, digits"),
    ],
)
def test_load_refuses_bad_options_before_signing_in(
    loaded: list[dict[str, Any]], args: list[str], message: str
) -> None:
    result = runner.invoke(app, ["cloud", "load", *args])
    assert result.exit_code == 2 and message in plain(result.output)
    assert loaded == []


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
