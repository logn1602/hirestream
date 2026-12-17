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

REDSHIFT_BASE_RPU: Final = 4
REDSHIFT_MAX_RPU: Final = 8
