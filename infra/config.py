"""Fixed settings of the CDK app. Nothing here is account-specific (ADR-0058)."""

from typing import Final

REGION: Final = "us-east-1"
"""SPEC §16's Region. The account is left to deploy time, so synth needs no credentials."""

AVAILABILITY_ZONES: Final = ("us-east-1a", "us-east-1b", "us-east-1c")
"""Named, not looked up: a stack without an account resolves only two AZs, and a Redshift
Serverless workgroup needs subnets in three."""

TAGS: Final = {"project": "hirestream", "owner": "logn1602", "env": "demo"}

GITHUB_REPO: Final = "logn1602/hirestream"
GITHUB_ENVIRONMENT: Final = "aws-demo"
"""The GitHub Environment whose jobs may assume the deploy role (SPEC §17)."""

CDK_QUALIFIER: Final = "hnb659fds"
"""The default `cdk bootstrap` qualifier; the deploy role may assume only its roles."""

PIPELINE_ROLE_PREFIX: Final = "hirestream-pipeline-"
"""Only roles named with this prefix may read `bronze/` (SPEC §16: bronze readable only by
pipeline roles)."""

STREAMS: Final = {
    "scheduling": "hirestream-interview-events",
    "jobboard": "hirestream-jobboard-events",
}
"""Bronze folder (`hirestream.generator.sinks.SOURCE_DIRS`) to its Kinesis stream (SPEC §16)."""

LAKE_EXPIRING_PREFIXES: Final = ("bronze/", "quarantine/")
LAKE_EXPIRY_DAYS: Final = 30

EMR_IDLE_STOP_MINUTES: Final = 15

EMR_ACCOUNT_VCPU_QUOTA: Final = 16
"""Service Quotas L-D05C8A75, "Max concurrent vCPUs per account", read on 2026-12-17 (the
default). The application's cap may not exceed it (ADR-0003 G9); raising it is Shubh's call."""
EMR_MAX_VCPU: Final = 16
EMR_MAX_MEMORY_GB: Final = 64
EMR_MAX_DISK_GB: Final = 200
"""The cap on everything the application runs at once: about $0.97 an hour on ARM64 at most."""

REDSHIFT_BASE_RPU: Final = 4
REDSHIFT_MAX_RPU: Final = 8
REDSHIFT_DAILY_RPU_HOURS: Final = 5
"""Past this, the workgroup refuses queries until the next UTC day: $1.88 at $0.375 an RPU-hour,
above T4.4's stop point (1.5 times its 3 RPU-hour estimate) and every other session's need."""
