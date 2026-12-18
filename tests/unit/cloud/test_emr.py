"""Submitting, waiting, cancelling (ADR-0060, ADR-0003 G12). EMR Serverless is a fake that
plays a run's states, or botocore's Stubber, which checks each request against the API model;
S3 is moto's."""

import gzip
import re
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, cast

import boto3
import pytest
from botocore.exceptions import ClientError
from botocore.stub import Stubber

from hirestream.cloud import emr
from hirestream.cloud.aws import CloudError
from hirestream.cloud.emr import JobRun, Sizing, WaitTimeout
from hirestream.cloud.jobspec import JobSpec, entry_script
from hirestream.cloud.package import Package
from hirestream.transforms.common.session import LAUNCH_CONFS
from tests.unit.cloud.conftest import DEPLOYMENT

if TYPE_CHECKING:
    from mypy_boto3_emr_serverless import EMRServerlessClient
    from mypy_boto3_s3 import S3Client

SIZING = Sizing(2, "7g", 4, "14g", 3, 60)
PACKAGE = Package(b"zip bytes", "ab" * 32, ("hirestream/__init__.py",))
SPEC = JobSpec(
    "silver",
    "r1",
    "2025-03-02T00:00:00Z",
    "s3a://hirestream-lake-test",
    "us-east-1",
    48,
    {"source": "scheduling", "mode": "incremental", "window_hours": 48},
)
LOGS = "emr-logs/applications/00app/jobs/jr1/"


def test_submit_parameters_carry_the_package_the_jvm_settings_and_the_sizing() -> None:
    params = emr.submit_parameters("s3://a/jobs/p.zip", SIZING)
    assert params.startswith("--py-files s3://a/jobs/p.zip --conf ")
    tokens = params.split(" ")
    pairs = [tokens[i + 1].split("=", 1) for i, token in enumerate(tokens) if token == "--conf"]
    confs = {key: value for key, value in pairs}
    assert {k: confs[k] for k in LAUNCH_CONFS} == dict(LAUNCH_CONFS)
    assert confs["spark.emr-serverless.driverEnv.TZ"] == "UTC"
    assert (confs["spark.driver.cores"], confs["spark.driver.memory"]) == ("2", "7g")
    assert (confs["spark.executor.cores"], confs["spark.executor.memory"]) == ("4", "14g")
    assert confs["spark.dynamicAllocation.maxExecutors"] == "3"
    # EMR refuses a job whose starting executors (its default: 3) exceed the maximum
    assert confs["spark.executor.instances"] == confs["spark.dynamicAllocation.initialExecutors"]
    assert confs["spark.dynamicAllocation.initialExecutors"] == "1"
    with pytest.raises(ValueError, match=r"a space: \['spark.driver.memory'\]"):
        emr.submit_parameters("s3://a/p.zip", Sizing(2, "7 g", 4, "14g", 3, 60))


@pytest.mark.parametrize("flex", [False, True])
def test_start_sends_the_whole_job_configuration(fake_aws: None, flex: bool) -> None:
    """botocore's Stubber checks the request against the API model, Flex's field included."""
    client = boto3.client("emr-serverless", region_name="us-east-1")
    with Stubber(client) as stubber:
        stubber.add_response(
            "start_job_run",
            {
                "applicationId": "00app",
                "jobRunId": "jr1",
                "arn": f"arn:aws:emr-serverless:us-east-1:{0:012}:/applications/00app/jobruns/jr1",
            },
            {
                "applicationId": "00app",
                "clientToken": "token",
                "executionRoleArn": DEPLOYMENT.job_role_arn,
                "name": "r1-silver-scheduling",
                "jobDriver": {
                    "sparkSubmit": {
                        "entryPoint": "s3://b/jobs/runs/r1/silver-scheduling.py",
                        "sparkSubmitParameters": emr.submit_parameters("s3://b/p.zip", SIZING),
                    }
                },
                "configurationOverrides": {
                    "monitoringConfiguration": {
                        "s3MonitoringConfiguration": {
                            "logUri": "s3://hirestream-artifacts-test/emr-logs/"
                        }
                    }
                },
                "executionTimeoutMinutes": 60,
                "flexExecution": {"enabled": flex},
                "tags": {"project": "hirestream", "owner": "logn1602", "env": "demo"},
            },
        )
        job_run_id = emr.start(
            client,
            DEPLOYMENT,
            name="r1-silver-scheduling",
            entry_uri="s3://b/jobs/runs/r1/silver-scheduling.py",
            package_uri="s3://b/p.zip",
            sizing=SIZING,
            client_token="token",
            flex=flex,
        )
        stubber.assert_no_pending_responses()
    assert job_run_id == "jr1"


class FakeEmr:
    """Plays `states` one poll at a time, then stays in the last; `on_end` runs when a final
    state is first read (EMR writing the driver's logs)."""

    def __init__(
        self, states: list[str], on_end: Callable[[], None] = lambda: None, billed_lag: int = 0
    ) -> None:
        self.states, self.on_end = states, on_end
        self.billed_lag = billed_lag  # reads of the final state that report no billed usage yet
        self.started: list[dict[str, Any]] = []
        self.cancelled: list[dict[str, Any]] = []
        self.cancel_error: Exception | None = None

    def start_job_run(self, **kwargs: Any) -> dict[str, Any]:
        self.started.append(kwargs)
        return {"applicationId": kwargs["applicationId"], "jobRunId": "jr1", "arn": "arn"}

    def get_job_run(self, *, applicationId: str, jobRunId: str) -> dict[str, Any]:
        state = self.states.pop(0) if len(self.states) > 1 else self.states[0]
        if state in emr.FINAL_STATES:
            self.on_end()
        details = "Job failed, please check complete logs" if state == "FAILED" else ""
        billed = {"vCPUHour": 0.25, "memoryGBHour": 1.0, "storageGBHour": 0.0}
        if state in emr.FINAL_STATES and self.billed_lag > 0:
            self.billed_lag -= 1
            billed = {}
        flex = self.started[-1].get("flexExecution", {}) if self.started else {}
        return {
            "jobRun": {
                "state": state,
                "stateDetails": details,
                "billedResourceUtilization": billed,
                "flexExecution": flex,
            }
        }

    def cancel_job_run(self, **kwargs: Any) -> dict[str, Any]:
        if self.cancel_error is not None:
            raise self.cancel_error
        self.cancelled.append(kwargs)
        return {}

    def client(self) -> "EMRServerlessClient":
        return cast("EMRServerlessClient", self)


class Clock:
    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds

    def __call__(self) -> float:
        return self.now


def test_wait_reports_each_state_once_and_backs_off() -> None:
    fake, clock = FakeEmr(["SUBMITTED", "SCHEDULED", "RUNNING", "RUNNING", "SUCCESS"]), Clock()
    lines: list[str] = []
    found = emr.wait(
        fake.client(),
        "00app",
        "jr1",
        timeout_seconds=600,
        echo=lines.append,
        sleep=clock.sleep,
        clock=clock,
    )
    assert found["state"] == "SUCCESS"
    assert lines == [f"job run jr1: {s}" for s in ("SUBMITTED", "SCHEDULED", "RUNNING", "SUCCESS")]
    assert clock.sleeps == [5, 10, 20, 30]


def test_wait_gives_up_at_its_timeout() -> None:
    fake, clock = FakeEmr(["RUNNING"]), Clock()
    with pytest.raises(WaitTimeout, match="job run jr1 was still RUNNING after 2 minutes"):
        emr.wait(
            fake.client(),
            "00app",
            "jr1",
            timeout_seconds=120,
            echo=print,
            sleep=clock.sleep,
            clock=clock,
        )
    assert clock.now >= 120


def s3_client() -> "S3Client":
    return boto3.client("s3", region_name="us-east-1")


def put_logs(s3: "S3Client", prefix: str, stdout: str, stderr: str) -> None:
    for name, text in (("stdout.gz", stdout), ("stderr.gz", stderr)):
        key = f"{prefix}SPARK_DRIVER/{name}"
        s3.put_object(
            Bucket=DEPLOYMENT.artifacts_bucket, Key=key, Body=gzip.compress(text.encode())
        )


def submit(fake: FakeEmr, clock: Clock, lines: list[str], *, flex: bool = False) -> JobRun:
    return emr.run(
        s3_client(),
        fake.client(),
        DEPLOYMENT,
        SPEC,
        PACKAGE,
        SIZING,
        echo=lines.append,
        flex=flex,
        sleep=clock.sleep,
        clock=clock,
    )


def test_a_flex_run_asks_for_flex_and_reports_it(fake_aws: None) -> None:
    s3 = s3_client()
    fake = FakeEmr(["RUNNING", "SUCCESS"], lambda: put_logs(s3, LOGS, "", ""))
    found = submit(fake, Clock(), [], flex=True)
    assert fake.started[0]["flexExecution"] == {"enabled": True}
    assert found.flex
    standard = FakeEmr(["SUCCESS"], lambda: put_logs(s3, LOGS, "", ""))
    assert not submit(standard, Clock(), []).flex
    assert standard.started[0]["flexExecution"] == {"enabled": False}


def test_a_run_waits_for_emr_to_report_its_billed_usage(fake_aws: None) -> None:
    s3 = s3_client()
    lagging = FakeEmr(["RUNNING", "SUCCESS"], lambda: put_logs(s3, LOGS, "", ""), billed_lag=3)
    clock = Clock()
    found = submit(lagging, clock, [])
    assert found.billed == {"vCPUHour": 0.25, "memoryGBHour": 1.0, "storageGBHour": 0.0}
    assert clock.sleeps[-3:] == [emr.POLL_SECONDS[0]] * 3
    never = FakeEmr(["FAILED"], lambda: put_logs(s3, LOGS, "", ""), billed_lag=emr.BILLED_TRIES)
    clock = Clock()
    assert submit(never, clock, []).billed == {}  # a run refused before it started a worker
    assert clock.sleeps.count(emr.POLL_SECONDS[0]) == emr.BILLED_TRIES - 1


def test_a_run_uploads_starts_waits_and_reads_the_driver(fake_aws: None) -> None:
    s3 = s3_client()
    fake = FakeEmr(["PENDING", "RUNNING", "SUCCESS"], lambda: put_logs(s3, LOGS, "out\n", "err\n"))
    lines: list[str] = []
    found = submit(fake, Clock(), lines)
    assert found == JobRun(
        "jr1",
        "SUCCESS",
        "",
        "out\n",
        "err\n",
        {"vCPUHour": 0.25, "memoryGBHour": 1.0, "storageGBHour": 0.0},
    )
    bucket = DEPLOYMENT.artifacts_bucket
    package = f"jobs/{PACKAGE.name}"
    assert lines[0] == f"uploaded s3://{bucket}/{package}"
    assert s3.get_object(Bucket=bucket, Key=package)["Body"].read() == PACKAGE.data
    script = entry_script(SPEC)
    entry = "jobs/runs/r1/silver-scheduling.py"
    assert s3.get_object(Bucket=bucket, Key=entry)["Body"].read().decode() == script
    (started,) = fake.started
    assert re.fullmatch(r"[0-9a-f]{32}", started["clientToken"])
    assert started["jobDriver"]["sparkSubmit"]["entryPoint"] == f"s3://{bucket}/{entry}"
    assert (
        f"--py-files s3://{bucket}/{package} "
        in started["jobDriver"]["sparkSubmit"]["sparkSubmitParameters"]
    )
    assert fake.cancelled == []

    again: list[str] = []
    second = FakeEmr(["SUCCESS"])
    submit(second, Clock(), again)
    assert not [line for line in again if line.startswith("uploaded")]  # the package is there
    # the same spec submitted again is a new run, not the first one returned by its token
    assert second.started[0]["clientToken"] != started["clientToken"]


def test_the_last_attempts_logs_are_read(fake_aws: None) -> None:
    s3 = s3_client()
    put_logs(s3, LOGS, "first\n", "")
    put_logs(s3, f"{LOGS}attempts/2/", "second\n", "")
    assert emr.driver_output(s3, DEPLOYMENT, "jr1", sleep=Clock().sleep) == ("second\n", "")


def test_missing_logs_are_waited_for_then_given_up_on(fake_aws: None) -> None:
    clock = Clock()
    assert emr.driver_output(s3_client(), DEPLOYMENT, "jr1", sleep=clock.sleep) == ("", "")
    assert clock.sleeps == [5, 5, 5]


def test_a_run_past_its_time_is_cancelled(fake_aws: None) -> None:
    fake = FakeEmr(["RUNNING"])
    lines: list[str] = []
    with pytest.raises(WaitTimeout, match="still RUNNING after 70 minutes"):
        submit(fake, Clock(), lines)
    assert fake.cancelled == [{"applicationId": "00app", "jobRunId": "jr1"}]
    assert lines[-1] == "job run jr1: cancelling"


def test_ctrl_c_cancels_the_run(fake_aws: None) -> None:
    fake, clock = FakeEmr(["RUNNING"]), Clock()

    def interrupted(seconds: float) -> None:
        raise KeyboardInterrupt

    clock.sleep = interrupted  # type: ignore[method-assign]
    with pytest.raises(KeyboardInterrupt):
        submit(fake, clock, [])
    assert fake.cancelled == [{"applicationId": "00app", "jobRunId": "jr1"}]


def test_a_cancel_that_fails_is_reported_not_raised() -> None:
    fake = FakeEmr(["RUNNING"])
    lines: list[str] = []
    fake.cancel_error = ClientError({"Error": {"Code": "ExpiredToken", "Message": "m"}}, "Cancel")
    emr.cancel(fake.client(), "00app", "jr1", lines.append)
    assert lines == [
        "could not cancel job run jr1: An error occurred (ExpiredToken) when calling the Cancel "
        "operation: m; EMR's timeout will end it"
    ]


def test_an_s3_error_says_what_it_stopped(fake_aws: None) -> None:
    s3 = s3_client()
    s3.delete_bucket(Bucket=DEPLOYMENT.artifacts_bucket)
    with pytest.raises(
        CloudError, match=r"cannot check s3://hirestream-artifacts-test/jobs/.*NoSuchBucket"
    ):
        submit(FakeEmr(["SUCCESS"]), Clock(), [])
