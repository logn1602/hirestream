"""Run one job on EMR Serverless and wait for it (ADR-0060, ADR-0003 G12).

`run` uploads the package zip when the artifacts bucket lacks it, uploads the job's entry script,
starts the run with the full Spark configuration (EMR 8.1 merges the application's with the
job's, ADR-0002, so nothing is left to either), polls until it ends, and fetches the driver's
output. The laptop stops waiting a few minutes after EMR's own timeout would, and cancels the
run then, on Ctrl-C, or when it can't read the run's state, so a run never outlives the command
that started it unnoticed.
"""

from __future__ import annotations

import gzip
import time
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

from botocore.exceptions import BotoCoreError, ClientError

from hirestream.cloud.aws import TAGS, CloudError, Deployment
from hirestream.cloud.jobspec import JobSpec, entry_script
from hirestream.cloud.package import Package
from hirestream.transforms.common.session import LAUNCH_CONFS, UTC

if TYPE_CHECKING:
    from mypy_boto3_emr_serverless import EMRServerlessClient
    from mypy_boto3_s3 import S3Client

Echo = Callable[[str], None]
FINAL_STATES: Final = frozenset({"SUCCESS", "FAILED", "CANCELLED"})
JOBS_PREFIX: Final = "jobs/"  # the job role reads it (HirestreamCompute)
LOGS_PREFIX: Final = "emr-logs/"  # the application writes its logs here (HirestreamCompute)
WAIT_MARGIN_MINUTES: Final = 10  # queueing and start-up beyond EMR's own timeout
POLL_SECONDS: Final = (5.0, 30.0)  # first and longest pause between polls
BILLED_TRIES: Final = 12  # reads of an ended run, POLL_SECONDS[0] apart, for its billed usage


@dataclass(frozen=True)
class Sizing:
    """The workers a job asks for. EMR Serverless adds about 10% memory overhead to each, and
    the application's cap (HirestreamCompute) must hold the driver and every executor."""

    driver_cores: int
    driver_memory: str
    executor_cores: int
    executor_memory: str
    max_executors: int
    timeout_minutes: int


@dataclass(frozen=True)
class JobRun:
    job_run_id: str
    state: str
    details: str
    stdout: str
    stderr: str
    billed: Mapping[str, Any]
    flex: bool = False  # as the run itself reports it


class WaitTimeout(CloudError):
    """The run hadn't ended by the time the laptop stopped waiting; it was cancelled."""


def submit_parameters(package_uri: str, sizing: Sizing) -> str:
    """`spark-submit`'s arguments: the package, the JVM settings every session needs
    (`LAUNCH_CONFS`, ADR-0018) and the sizing. The values hold no spaces, so no quoting."""
    confs = {
        **LAUNCH_CONFS,
        "spark.emr-serverless.driverEnv.TZ": UTC,
        "spark.driver.cores": str(sizing.driver_cores),
        "spark.driver.memory": sizing.driver_memory,
        "spark.executor.cores": str(sizing.executor_cores),
        "spark.executor.memory": sizing.executor_memory,
        "spark.dynamicAllocation.maxExecutors": str(sizing.max_executors),
        # EMR Serverless starts 3 executors unless told otherwise, and refuses a job whose
        # maximum is lower. One to start; dynamic allocation adds the rest when tasks wait.
        "spark.executor.instances": "1",
        "spark.dynamicAllocation.initialExecutors": "1",
    }
    if spaced := sorted(k for k, v in confs.items() if not v or any(c.isspace() for c in v)):
        raise ValueError(f"Spark settings with an empty value or a space: {spaced}")
    return " ".join([f"--py-files {package_uri}", *(f"--conf {k}={v}" for k, v in confs.items())])


def run(
    s3: S3Client,
    emr: EMRServerlessClient,
    deployment: Deployment,
    spec: JobSpec,
    package: Package,
    sizing: Sizing,
    *,
    echo: Echo,
    flex: bool = False,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> JobRun:
    bucket = deployment.artifacts_bucket
    package_key = f"{JOBS_PREFIX}{package.name}"
    if put_if_absent(s3, bucket, package_key, package.data):
        echo(f"uploaded s3://{bucket}/{package_key}")
    script = entry_script(spec)
    entry_key = f"{JOBS_PREFIX}runs/{spec.run_id}/{spec.name}.py"
    _call("upload the entry script", s3.put_object, Bucket=bucket, Key=entry_key, Body=script)
    job_run_id = start(
        emr,
        deployment,
        name=f"{spec.run_id}-{spec.name}",
        entry_uri=f"s3://{bucket}/{entry_key}",
        package_uri=f"s3://{bucket}/{package_key}",
        sizing=sizing,
        flex=flex,
        # One token per submit: botocore's retries of this call can't start a second run, and
        # submitting the same job spec again (after a failure, say) starts a new one.
        client_token=uuid.uuid4().hex,
    )
    echo(f"job run {job_run_id} started")
    try:
        found = wait(
            emr,
            deployment.application_id,
            job_run_id,
            timeout_seconds=(sizing.timeout_minutes + WAIT_MARGIN_MINUTES) * 60,
            echo=echo,
            sleep=sleep,
            clock=clock,
        )
    except (KeyboardInterrupt, CloudError):  # a timeout, Ctrl-C, or a sign-in that expired
        cancel(emr, deployment.application_id, job_run_id, echo)
        raise
    stdout, stderr = driver_output(s3, deployment, job_run_id, sleep=sleep)
    billed = billed_usage(emr, deployment.application_id, job_run_id, found, sleep=sleep)
    flexed = bool(found.get("flexExecution", {}).get("enabled", False))
    details = found.get("stateDetails", "")
    return JobRun(job_run_id, found["state"], details, stdout, stderr, billed, flexed)


def start(
    emr: EMRServerlessClient,
    deployment: Deployment,
    *,
    name: str,
    entry_uri: str,
    package_uri: str,
    sizing: Sizing,
    client_token: str,
    flex: bool = False,
) -> str:
    """Start the run. `flex` puts its executors on EMR's spare capacity, at a discount: they can
    be reclaimed (Spark reruns their tasks), and the run fails if none joins within 20 minutes;
    the driver stays on standard capacity (ADR-0061)."""
    response = _call(
        "start the job run",
        emr.start_job_run,
        applicationId=deployment.application_id,
        clientToken=client_token,
        executionRoleArn=deployment.job_role_arn,
        name=name,
        jobDriver={
            "sparkSubmit": {
                "entryPoint": entry_uri,
                "sparkSubmitParameters": submit_parameters(package_uri, sizing),
            }
        },
        configurationOverrides={
            "monitoringConfiguration": {
                "s3MonitoringConfiguration": {
                    "logUri": f"s3://{deployment.artifacts_bucket}/{LOGS_PREFIX}"
                }
            }
        },
        executionTimeoutMinutes=sizing.timeout_minutes,
        flexExecution={"enabled": flex},
        tags=dict(TAGS),
    )
    return str(response["jobRunId"])


def wait(
    emr: EMRServerlessClient,
    application_id: str,
    job_run_id: str,
    *,
    timeout_seconds: float,
    echo: Echo,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, Any]:
    """The run once it has ended, printing each state it passes through. Pauses double from 5
    to 30 seconds. Raises WaitTimeout, without cancelling, after `timeout_seconds`."""
    deadline = clock() + timeout_seconds
    pause, longest = POLL_SECONDS
    last = None
    while True:
        found: dict[str, Any] = dict(
            _call(
                "read the job run",
                emr.get_job_run,
                applicationId=application_id,
                jobRunId=job_run_id,
            )["jobRun"]
        )
        state = found["state"]
        if state != last:
            details = found.get("stateDetails")
            echo(f"job run {job_run_id}: {state}{f' ({details})' if details else ''}")
            last = state
        if state in FINAL_STATES:
            return found
        if clock() >= deadline:
            raise WaitTimeout(
                f"job run {job_run_id} was still {state} after {timeout_seconds / 60:.0f} minutes"
            )
        sleep(pause)
        pause = min(pause * 2, longest)


def billed_usage(
    emr: EMRServerlessClient,
    application_id: str,
    job_run_id: str,
    found: Mapping[str, Any],
    *,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """The ended run's billed usage. EMR fills it in some seconds after the run ends, so the
    poll that saw the final state can read zeros; a run that never started a worker stays at
    zero after the last try. A failed read keeps what was read: the run is over either way."""
    for attempt in range(BILLED_TRIES):
        billed = dict(found.get("billedResourceUtilization") or {})
        if any(billed.values()) or attempt == BILLED_TRIES - 1:
            break
        sleep(POLL_SECONDS[0])
        try:
            found = emr.get_job_run(applicationId=application_id, jobRunId=job_run_id)["jobRun"]
        except (ClientError, BotoCoreError):
            break
    return billed


def cancel(emr: EMRServerlessClient, application_id: str, job_run_id: str, echo: Echo) -> None:
    """Ask EMR to stop the run. A failure is reported, not raised: the caller is already
    stopping, and EMR's own timeout still ends the run."""
    try:
        emr.cancel_job_run(applicationId=application_id, jobRunId=job_run_id)
    except (ClientError, BotoCoreError) as exc:
        echo(f"could not cancel job run {job_run_id}: {exc}; EMR's timeout will end it")
        return
    echo(f"job run {job_run_id}: cancelling")


def driver_output(
    s3: S3Client,
    deployment: Deployment,
    job_run_id: str,
    *,
    tries: int = 4,
    sleep: Callable[[float], None] = time.sleep,
) -> tuple[str, str]:
    """The driver's stdout and stderr of the run's last attempt. EMR writes them as the run
    ends, so they can lag its final state by a few seconds."""
    prefix = f"{LOGS_PREFIX}applications/{deployment.application_id}/jobs/{job_run_id}/"
    for attempt in range(tries):
        found = _driver_logs(s3, deployment.artifacts_bucket, prefix)
        if "stdout.gz" in found or attempt == tries - 1:
            break
        sleep(POLL_SECONDS[0])
    texts = []
    for name in ("stdout.gz", "stderr.gz"):
        key = found.get(name)
        if key is None:
            texts.append("")
            continue
        body = _call(
            "read the driver's output",
            s3.get_object,
            Bucket=deployment.artifacts_bucket,
            Key=key,
        )["Body"].read()
        texts.append(gzip.decompress(body).decode("utf-8", errors="replace"))
    return texts[0], texts[1]


def _driver_logs(s3: S3Client, bucket: str, prefix: str) -> dict[str, str]:
    """The newest attempt's driver logs under `prefix`, by file name."""
    keys: list[str] = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        keys.extend(o["Key"] for o in page.get("Contents", []))
    found: dict[str, str] = {}
    for key in sorted(keys):  # a later attempt's folder sorts after an earlier one's
        folder, _, name = key.rpartition("/")
        if folder.endswith("SPARK_DRIVER"):
            found[name] = key
    return found


def put_if_absent(s3: S3Client, bucket: str, key: str, data: bytes) -> bool:
    """Upload `data` unless the key exists; True if it uploaded. A package's key is its hash,
    so an existing key holds these bytes."""
    try:
        s3.head_object(Bucket=bucket, Key=key)
        return False
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") not in ("404", "NoSuchKey", "NotFound"):
            raise CloudError(f"cannot check s3://{bucket}/{key}: {exc}") from exc
    _call("upload the package", s3.put_object, Bucket=bucket, Key=key, Body=data)
    return True


def _call(what: str, method: Callable[..., Any], **kwargs: Any) -> Any:
    try:
        return method(**kwargs)
    except (ClientError, BotoCoreError) as exc:
        raise CloudError(f"cannot {what}: {exc}") from exc
