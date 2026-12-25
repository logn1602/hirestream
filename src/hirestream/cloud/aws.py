"""Signing in, and finding what the stacks deployed (ADR-0058, ADR-0060, ADR-0062).

Every command of `hirestream cloud` runs as the profile in `AWS_PROFILE`, the IAM user signed in
with `aws login` (short-lived credentials; never access keys), in us-east-1. The buckets, the EMR
application, the job role and the warehouse come from the stacks' outputs, and the warehouse's
admin secret from its namespace, so nothing account-specific is committed. Reading them is free
and changes nothing.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

import boto3
from botocore.exceptions import BotoCoreError, ClientError

if TYPE_CHECKING:
    from mypy_boto3_cloudformation import CloudFormationClient

REGION: Final = "us-east-1"  # SPEC §16
PROFILE_ENV: Final = "AWS_PROFILE"
TAGS: Final = {"project": "hirestream", "owner": "logn1602", "env": "demo"}  # infra/config.py
OUTPUTS: Final[Mapping[str, tuple[str, ...]]] = {
    "HirestreamLake": ("LakeBucketName", "ArtifactsBucketName"),
    "HirestreamCompute": ("ApplicationId", "JobRoleArn"),
}
WAREHOUSE_OUTPUTS: Final[Mapping[str, tuple[str, ...]]] = {
    "HirestreamLake": ("LakeBucketName",),
    "HirestreamWarehouse": ("WorkgroupName", "NamespaceName", "DatabaseName", "CopyRoleArn"),
}

STREAMING_OUTPUTS: Final[Mapping[str, tuple[str, ...]]] = {
    "HirestreamLake": ("LakeBucketName",),
    "HirestreamStreaming": (
        "SchedulingStreamName",
        "SchedulingDeliveryStreamName",
        "JobboardStreamName",
        "JobboardDeliveryStreamName",
    ),
}


class CloudError(RuntimeError):
    """A cloud command can't go on; the message says why and what to do."""


@dataclass(frozen=True)
class Deployment:
    lake_bucket: str
    artifacts_bucket: str
    application_id: str
    job_role_arn: str
    region: str = REGION

    @property
    def lake_root(self) -> str:
        return f"s3a://{self.lake_bucket}"

    @property
    def job_role_name(self) -> str:
        return self.job_role_arn.rpartition("/")[2]


@dataclass(frozen=True)
class WarehouseDeployment:
    """What `cloud load` needs: the lake bucket, the workgroup and its database, the role COPY
    reads the lake as, and the admin secret the Data API signs in with."""

    lake_bucket: str
    workgroup: str
    namespace: str
    database: str
    copy_role_arn: str
    secret_arn: str


@dataclass(frozen=True)
class StreamingDeployment:
    """What `cloud live-tail` needs: the bucket the streams end in, and per bronze source its
    Kinesis stream and the Firehose that delivers it."""

    lake_bucket: str
    streams: Mapping[str, str]
    firehoses: Mapping[str, str]


def session(environ: Mapping[str, str] | None = None) -> boto3.Session:
    """A session as `AWS_PROFILE`, in us-east-1. Refuses to fall back on whatever else the
    environment holds, such as access keys."""
    environ = os.environ if environ is None else environ
    profile = environ.get(PROFILE_ENV)
    if not profile:
        raise CloudError(
            f"{PROFILE_ENV} is not set: sign in with `aws login --profile hirestream`, then run "
            f"with {PROFILE_ENV}=hirestream (ADR-0058)"
        )
    try:
        found = boto3.Session(profile_name=profile, region_name=REGION)
        # Now, not at the first call: a profile that isn't configured, or a credential provider
        # whose package is missing (`aws login` needs botocore's crt extra), is then one line.
        credentials = found.get_credentials()
    except BotoCoreError as exc:
        raise CloudError(f"profile {profile}: {exc}") from exc
    if credentials is None:
        raise CloudError(
            f"profile {profile} has no credentials: sign in with `aws login --profile {profile}`"
        )
    return found


def resolve(cloudformation: CloudFormationClient) -> Deployment:
    """The deployment the stacks describe; refuses when one isn't deployed."""
    found = _outputs(cloudformation, OUTPUTS)
    return Deployment(
        lake_bucket=found["LakeBucketName"],
        artifacts_bucket=found["ArtifactsBucketName"],
        application_id=found["ApplicationId"],
        job_role_arn=found["JobRoleArn"],
    )


def resolve_warehouse(cloudformation: CloudFormationClient, serverless: Any) -> WarehouseDeployment:
    """The warehouse the stacks describe, with its namespace's admin secret, which is no output:
    CloudFormation has no attribute for it. `serverless` is a redshift-serverless client."""
    found = _outputs(cloudformation, WAREHOUSE_OUTPUTS)
    name = found["NamespaceName"]
    try:
        namespace = serverless.get_namespace(namespaceName=name)["namespace"]
    except (ClientError, BotoCoreError) as exc:
        raise CloudError(f"cannot read the namespace {name}: {exc}") from exc
    secret = namespace.get("adminPasswordSecretArn")
    if not secret:
        raise CloudError(
            f"the namespace {name} has no admin secret: HirestreamWarehouse sets "
            "ManageAdminPassword; deploy it again"
        )
    return WarehouseDeployment(
        lake_bucket=found["LakeBucketName"],
        workgroup=found["WorkgroupName"],
        namespace=name,
        database=found["DatabaseName"],
        copy_role_arn=found["CopyRoleArn"],
        secret_arn=str(secret),
    )


def resolve_streaming(cloudformation: CloudFormationClient) -> StreamingDeployment:
    """The streams the stacks describe; refuses when HirestreamStreaming isn't deployed."""
    found = _outputs(cloudformation, STREAMING_OUTPUTS)
    sources = ("scheduling", "jobboard")
    return StreamingDeployment(
        lake_bucket=found["LakeBucketName"],
        streams={s: found[f"{s.capitalize()}StreamName"] for s in sources},
        firehoses={s: found[f"{s.capitalize()}DeliveryStreamName"] for s in sources},
    )


def _outputs(
    cloudformation: CloudFormationClient, wanted: Mapping[str, tuple[str, ...]]
) -> dict[str, str]:
    found: dict[str, str] = {}
    for stack, keys in wanted.items():
        outputs = stack_outputs(cloudformation, stack)
        if missing := [k for k in keys if k not in outputs]:
            raise CloudError(f"{stack} has no output {', '.join(missing)}: deploy it again")
        found.update({k: outputs[k] for k in keys})
    return found


def stack_outputs(cloudformation: CloudFormationClient, stack: str) -> dict[str, str]:
    try:
        stacks = cloudformation.describe_stacks(StackName=stack)["Stacks"]
    except ClientError as exc:
        if "does not exist" in str(exc):
            raise CloudError(
                f'{stack} is not deployed: `make cloud-deploy STACKS="{stack}"` deploys it and '
                "what it needs (asks first: it bills)"
            ) from exc
        raise CloudError(f"cannot read {stack}: {exc}") from exc
    except BotoCoreError as exc:  # no credentials, an expired sign-in, no network
        raise CloudError(f"cannot read {stack}: {exc}") from exc
    status = stacks[0]["StackStatus"]
    if not status.endswith("_COMPLETE") or status.startswith(("DELETE", "ROLLBACK")):
        raise CloudError(f"{stack} is {status}, not deployed")
    return {o["OutputKey"]: o["OutputValue"] for o in stacks[0].get("Outputs", [])}
