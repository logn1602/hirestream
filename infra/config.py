"""Fixed settings of the CDK app. Nothing here is account-specific (ADR-0058)."""

from typing import Final

REGION: Final = "us-east-1"
"""SPEC §16's Region. The account is left to deploy time, so synth needs no credentials."""

AVAILABILITY_ZONES: Final = ("us-east-1a", "us-east-1b", "us-east-1c")
"""Named, not looked up: a stack without an account resolves only two AZs, and a Redshift
Serverless workgroup needs subnets in three."""

TAGS: Final = {"project": "hirestream", "owner": "logn1602", "env": "demo"}

GITHUB_REPO: Final = "logn1602/hirestream"
GITHUB_SUBJECT_REPO: Final = "logn1602@90748064/hirestream@1382675152"
"""The repository as the `sub` claim of its OIDC tokens names it. GitHub gives a repository created
after 2026-07-15, as this one is, its immutable subject format: the owner and the repository each
with its numeric id, so a renamed repository, or another one created later under the same name,
can't match. The ids are public; RUNBOOK "Deploy and destroy" checks this value against
`gh api repos/logn1602/hirestream/actions/oidc/customization/sub` (ADR-0063)."""
GITHUB_ENVIRONMENT: Final = "aws-demo"
"""The GitHub Environment whose jobs may assume the deploy role (SPEC §17)."""
GITHUB_DEPLOY_ROLE: Final = "hirestream-github-deploy"
"""The role `deploy.yml` and `destroy.yml` assume. A fixed name, so the workflows build its ARN
from the account id alone, which they hold as a secret of the Environment (ADR-0063)."""

SESSION_STACKS: Final = (
    "HirestreamLake",
    "HirestreamStreaming",
    "HirestreamCompute",
    "HirestreamWarehouse",
)
"""What a cloud session deploys and `make cloud-destroy` removes (ADR-0059); the Makefile, the
teardown scripts and the workflows name the same four, and a test holds them to this."""

CDK_QUALIFIER: Final = "hnb659fds"
"""The default `cdk bootstrap` qualifier; the deploy role may assume only its roles."""
CDK_CLI_ROLES: Final = ("deploy", "file-publishing")
"""The bootstrap roles the CLI assumes for this app: the deploy role for CloudFormation and the
file-publishing role for the Lambda assets. Not the lookup role, which the CLI uses only for
context lookups and a template-only diff: the app makes no lookups, the workflows run no diff,
and CloudTrail shows T4.5b's runs never assumed it (ADR-0063). Not the image-publishing role (no
Docker assets) and not the execution role, which only CloudFormation may assume."""

PIPELINE_ROLE_PREFIX: Final = "hirestream-pipeline-"
"""Only roles named with this prefix may read `bronze/` (SPEC §16: bronze readable only by
pipeline roles)."""

STREAMS: Final = {
    "scheduling": "hirestream-interview-events",
    "jobboard": "hirestream-jobboard-events",
}
"""Bronze folder (`hirestream.generator.sinks.SOURCE_DIRS`) to its Kinesis stream (SPEC §16)."""

PII_SALT_PARAMETER: Final = "/hirestream/pii-salt"
"""The SSM SecureString `make cloud-salt` writes (`hirestream.cloud.salt.PARAMETER`). CDK never
creates it, so its value never reaches a template; it only grants the job role read access."""

LAKE_EXPIRING_PREFIXES: Final = ("bronze/", "quarantine/")
LAKE_EXPIRY_DAYS: Final = 30
# The Redshift load's COPY manifests (ADR-0062): read once by the load that wrote them.
LOADS_PREFIX: Final = "loads/"
LOADS_EXPIRY_DAYS: Final = 1

EMR_IDLE_STOP_MINUTES: Final = 15

EMR_ACCOUNT_VCPU_QUOTA: Final = 16
"""Service Quotas L-D05C8A75, "Max concurrent vCPUs per account", read on 2026-12-17 (the
default). The application's cap may not exceed it (ADR-0003 G9); raising it needs a new decision."""
EMR_MAX_VCPU: Final = 16
EMR_MAX_MEMORY_GB: Final = 64
EMR_MAX_DISK_GB: Final = 200
"""The cap on everything the application runs at once: about $0.97 an hour on ARM64 at most."""

REDSHIFT_NAMESPACE: Final = "hirestream"
REDSHIFT_ADMIN_USER: Final = "hirestream_admin"
REDSHIFT_ADMIN_SECRET: Final = f"redshift!{REDSHIFT_NAMESPACE}-{REDSHIFT_ADMIN_USER}"
"""The secret Redshift makes for the namespace's admin password (ADR-0062, seen in T4.4b). Its
ARN ends in a hyphen and six random characters; `infra/sweep-secrets.sh` deletes it."""

REDSHIFT_BASE_RPU: Final = 4
REDSHIFT_MAX_RPU: Final = 8
REDSHIFT_DAILY_RPU_HOURS: Final = 5
"""Past this, the workgroup refuses queries until the next UTC day: $1.88 at $0.375 an RPU-hour,
above T4.4's stop point (1.5 times its 3 RPU-hour estimate) and every other session's need."""

BUDGET_TOTAL_USD: Final = 15
BUDGET_START: Final = "2026-12-01"
BUDGET_END: Final = "2027-05-31"
"""The budget for Phases 4 and 5 (2026-12-07): a custom period, which AWS deletes after its
end date. It alerts on actual spend; forecasts need weeks of history this account doesn't have."""
BUDGET_ALERT_PERCENTS: Final = (50, 80, 100)

DAILY_TRIPWIRE_USD: Final = 1
"""A day's spend above this alerts the next day: expected on a session day, and on any other day
a sign that something was left running."""
