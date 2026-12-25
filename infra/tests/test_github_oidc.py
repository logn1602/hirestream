"""HirestreamGithubOidc: only the aws-demo Environment's jobs, only what the workflows run.

The deploy role assumes the two bootstrap roles the CDK CLI uses, reads what the cloud targets
check, and may make three writes, each scoped to what a session leaves (ADR-0063). The workflows
run `make cloud-deploy` and `make cloud-destroy` as the laptop does, so every AWS call those
targets and their scripts make must be granted here: an IAM gap would otherwise show only when a
destroy fails in the cloud (ADR-0003 G11).
"""

import re
from pathlib import Path
from typing import Any

import pytest

from infra.config import (
    CDK_QUALIFIER,
    GITHUB_DEPLOY_ROLE,
    GITHUB_REPO,
    GITHUB_SUBJECT_REPO,
    REDSHIFT_ADMIN_SECRET,
    SESSION_STACKS,
)
from infra.stacks.github_oidc import READS
from infra.tests.conftest import as_list, joined, resources, statements, template
from infra.tests.policy import Request, grants

STACK = "HirestreamGithubOidc"
INFRA = Path(__file__).resolve().parents[1]
ACCOUNT = "{AWS::AccountId}"
ROLE = f"arn:aws:iam::{ACCOUNT}:role/{GITHUB_DEPLOY_ROLE}"
APPLICATION = f"arn:aws:emr-serverless:us-east-1:{ACCOUNT}:/applications/00fq1234abcd"
SECRETS = f"arn:aws:secretsmanager:us-east-1:{ACCOUNT}:secret:"
LOG_GROUPS = f"arn:aws:logs:us-east-1:{ACCOUNT}:log-group:/aws/lambda/"
LAKE_HANDLER = "HirestreamLake-CustomS3AutoDeleteObjectsCustomResou-AbCdEf123456"


def _granted(templates: dict[str, dict[str, Any]], action: str, resource: str, **tags: str) -> bool:
    return bool(grants(statements(templates, STACK), Request(ROLE, action, resource, tags=tags)))


def test_provider_trusts_github_for_sts(templates: dict[str, dict[str, Any]]) -> None:
    (provider,) = resources(template(templates, STACK).find_resources("AWS::IAM::OIDCProvider"))
    assert provider["Url"] == "https://token.actions.githubusercontent.com"
    assert provider["ClientIdList"] == ["sts.amazonaws.com"]


def test_only_the_aws_demo_environment_may_assume_the_role(
    templates: dict[str, dict[str, Any]],
) -> None:
    (role,) = resources(template(templates, STACK).find_resources("AWS::IAM::Role"))
    assert role["RoleName"] == "hirestream-github-deploy"
    assert role["MaxSessionDuration"] == 3600
    (trust,) = role["AssumeRolePolicyDocument"]["Statement"]
    assert trust["Action"] == "sts:AssumeRoleWithWebIdentity"
    # An exact match on the whole subject: a StringLike with a wildcard would let any branch,
    # pull request or other Environment in.
    assert set(trust["Condition"]) == {"StringEquals"}
    assert trust["Condition"]["StringEquals"] == {
        "token.actions.githubusercontent.com:aud": "sts.amazonaws.com",
        "token.actions.githubusercontent.com:sub": (
            "repo:logn1602@90748064/hirestream@1382675152:environment:aws-demo"
        ),
    }


def test_the_subject_names_this_repository_with_its_ids() -> None:
    # GitHub's immutable subject for a repository created after 2026-07-15: OWNER@ID/REPO@ID. The
    # first deploy.yml run (T4.5b) was refused because the trust named the repository without them.
    match = re.fullmatch(
        r"([A-Za-z0-9-]+)@([0-9]+)/([A-Za-z0-9._-]+)@([0-9]+)", GITHUB_SUBJECT_REPO
    )
    assert match is not None
    assert f"{match.group(1)}/{match.group(3)}" == GITHUB_REPO
    # logn1602's user id, the one in its noreply commit address.
    assert match.group(2) == "90748064"


def test_the_role_assumes_only_the_cli_roles_of_this_qualifier(
    templates: dict[str, dict[str, Any]],
) -> None:
    (statement,) = [s for s in statements(templates, STACK) if "sts:AssumeRole" in s["Action"]]
    assert as_list(statement["Action"]) == ["sts:AssumeRole"]
    assert sorted(joined(r) for r in as_list(statement["Resource"])) == [
        f"arn:aws:iam::{ACCOUNT}:role/cdk-{CDK_QUALIFIER}-{name}-role-{ACCOUNT}-us-east-1"
        for name in ("deploy", "file-publishing")
    ]

    def role(name: str, region: str = "us-east-1") -> str:
        return f"arn:aws:iam::{ACCOUNT}:role/cdk-{name}-role-{ACCOUNT}-{region}"

    assert _granted(templates, "sts:AssumeRole", role(f"{CDK_QUALIFIER}-deploy"))
    # Only CloudFormation assumes the execution role; there is no Docker asset to publish; the
    # lookup role serves context lookups and template-only diffs, which nothing here does.
    assert not _granted(templates, "sts:AssumeRole", role(f"{CDK_QUALIFIER}-cfn-exec"))
    assert not _granted(templates, "sts:AssumeRole", role(f"{CDK_QUALIFIER}-image-publishing"))
    assert not _granted(templates, "sts:AssumeRole", role(f"{CDK_QUALIFIER}-lookup"))
    # Another bootstrap's roles, or ours in another Region, are no business of this role.
    assert not _granted(templates, "sts:AssumeRole", role("otherqual-deploy"))
    assert not _granted(templates, "sts:AssumeRole", role(f"{CDK_QUALIFIER}-deploy", "eu-west-1"))


def _cloud_calls() -> set[tuple[str, str]]:
    """Every `aws <service> <operation>` the cloud make targets and their scripts run."""
    services = [
        "budgets",
        "cloudformation",
        "ec2",
        "emr-serverless",
        "firehose",
        "kinesis",
        "logs",
        "redshift-serverless",
        "resourcegroupstaggingapi",
        "secretsmanager",
        "sts",
    ]
    call = re.compile(rf"\b({'|'.join(map(re.escape, services))})\s+((?:[a-z]+-)+[a-z]+)\b")
    makefile = (INFRA.parent / "Makefile").read_text()
    texts = [makefile[makefile.index("# --- Cloud") :]]
    texts += [(INFRA / f"{s}.sh").read_text() for s in ("status", "stop-emr", "sweep-logs")]
    texts.append((INFRA / "sweep-secrets.sh").read_text())
    found = {(m.group(1), m.group(2)) for text in texts for m in call.finditer(text)}
    # status.sh describes a deleted VPC's parts through an array: `ec2 "${describe[@]}"`.
    status = (INFRA / "status.sh").read_text()
    found |= {("ec2", op) for op in re.findall(r"=\((describe-[a-z-]+) ", status)}
    return found


def _action(service: str, operation: str) -> str | None:
    if (service, operation) == ("sts", "get-caller-identity"):
        return None  # needs no permission
    if (service, operation) == ("budgets", "describe-budgets"):
        return "budgets:ViewBudget"
    prefix = {"resourcegroupstaggingapi": "tag"}.get(service, service)
    return f"{prefix}:{''.join(word.title() for word in operation.split('-'))}"


def test_every_call_of_the_cloud_targets_is_granted(templates: dict[str, dict[str, Any]]) -> None:
    calls = _cloud_calls()
    # The parse must find the calls that matter, or the test proves nothing.
    assert {
        ("emr-serverless", "stop-application"),
        ("logs", "delete-log-group"),
        ("secretsmanager", "delete-secret"),
        ("cloudformation", "describe-stacks"),
        ("resourcegroupstaggingapi", "get-resources"),
        ("ec2", "describe-security-groups"),
    } <= calls
    where = {
        "emr-serverless:StopApplication": (APPLICATION, {"project": "hirestream"}),
        "logs:DeleteLogGroup": (LOG_GROUPS + LAKE_HANDLER, {}),
        "secretsmanager:DeleteSecret": (f"{SECRETS}{REDSHIFT_ADMIN_SECRET}-Ab12Cd", {}),
    }
    missing = []
    for service, operation in sorted(calls):
        action = _action(service, operation)
        if action is None:
            continue
        resource, tags = where.get(action, ("arn:aws:any:us-west-2:123:resource/x", {}))
        if not _granted(templates, action, resource, **tags):
            missing.append(action)
    assert missing == []


def test_reads_are_reads_and_grant_no_data(templates: dict[str, dict[str, Any]]) -> None:
    assert all(re.match(r"[a-z0-9-]+:(Describe|Get|List|View)[A-Za-z]+$", a) for a in READS)
    # Nothing that reads the lake, the salt or the warehouse's password, and no way to make keys
    # or pass roles: what the role changes, it changes through CloudFormation.
    for action, resource in [
        ("s3:GetObject", "arn:aws:s3:::lake-bucket/bronze/a.jsonl.gz"),
        ("s3:GetObject", "arn:aws:s3:::lake-bucket/gold/dim_date/part-0.parquet"),
        ("ssm:GetParameter", f"arn:aws:ssm:us-east-1:{ACCOUNT}:parameter/hirestream/pii-salt"),
        ("kms:Decrypt", f"arn:aws:kms:us-east-1:{ACCOUNT}:key/any"),
        ("secretsmanager:GetSecretValue", f"{SECRETS}{REDSHIFT_ADMIN_SECRET}-Ab12Cd"),
        ("iam:CreateAccessKey", f"arn:aws:iam::{ACCOUNT}:user/laptop-admin"),
        ("iam:PassRole", f"arn:aws:iam::{ACCOUNT}:role/hirestream-pipeline-emr"),
        ("cloudformation:DeleteStack", f"arn:aws:cloudformation:us-east-1:{ACCOUNT}:stack/x/1"),
        ("emr-serverless:StartJobRun", APPLICATION),
    ]:
        assert not _granted(templates, action, resource, project="hirestream"), action


def test_the_role_stops_only_hirestream_emr_applications(
    templates: dict[str, dict[str, Any]],
) -> None:
    stop = "emr-serverless:StopApplication"
    assert _granted(templates, stop, APPLICATION, project="hirestream")
    assert not _granted(templates, stop, APPLICATION, project="someone-else")
    assert not _granted(templates, stop, APPLICATION)  # untagged
    elsewhere = APPLICATION.replace("us-east-1", "us-west-2")
    assert not _granted(templates, stop, elsewhere, project="hirestream")


@pytest.mark.parametrize("stack", SESSION_STACKS)
def test_the_role_deletes_a_session_stacks_lambda_log_groups(
    templates: dict[str, dict[str, Any]], stack: str
) -> None:
    group = f"{LOG_GROUPS}{stack}-SomeHandler-AbCdEf123456"
    assert _granted(templates, "logs:DeleteLogGroup", group)
    assert _granted(templates, "logs:DeleteLogGroup", group + ":*")  # the form some calls use


@pytest.mark.parametrize(
    "group",
    [
        "HirestreamMonitoring-AWS679f53fac002430cb0da5b7982bd-AbCdEf",  # stays between sessions
        "HirestreamGithubOidc-Handler-AbCdEf",
        "HirestreamLakeOther-Handler-AbCdEf",  # not the stack's prefix
        "someone-elses-function",
    ],
)
def test_the_role_keeps_every_other_log_group(
    templates: dict[str, dict[str, Any]], group: str
) -> None:
    assert not _granted(templates, "logs:DeleteLogGroup", LOG_GROUPS + group)
    other_region = f"arn:aws:logs:eu-west-1:{ACCOUNT}:log-group:/aws/lambda/{LAKE_HANDLER}"
    assert not _granted(templates, "logs:DeleteLogGroup", other_region)


@pytest.mark.parametrize("suffix", ["Ab12Cd", "zZ09-_", "a1b2c3"])
def test_the_secret_pattern_covers_the_random_suffix(
    templates: dict[str, dict[str, Any]], suffix: str
) -> None:
    # Secrets Manager appends a hyphen and six random characters to the name in the ARN.
    assert REDSHIFT_ADMIN_SECRET == "redshift!hirestream-hirestream_admin"
    secret = f"{SECRETS}{REDSHIFT_ADMIN_SECRET}-{suffix}"
    assert _granted(templates, "secretsmanager:DeleteSecret", secret)


@pytest.mark.parametrize(
    "name",
    [
        f"{REDSHIFT_ADMIN_SECRET}-old-Ab12Cd",  # a longer name sharing the prefix
        f"{REDSHIFT_ADMIN_SECRET}-Ab12C",  # five characters is no ARN of the secret
        f"{REDSHIFT_ADMIN_SECRET}",  # nor the bare name
        "redshift!hirestream-other_admin-Ab12Cd",
        "redshift!other-hirestream_admin-Ab12Cd",
        "hirestream/pii-salt-Ab12Cd",
    ],
)
def test_the_role_deletes_no_other_secret(templates: dict[str, dict[str, Any]], name: str) -> None:
    assert not _granted(templates, "secretsmanager:DeleteSecret", f"{SECRETS}{name}")


def test_five_statements_all_allow(templates: dict[str, dict[str, Any]]) -> None:
    found = statements(templates, STACK)
    assert {s["Effect"] for s in found} == {"Allow"}
    assert sorted(s["Sid"] for s in found) == [
        "AssumeCdkCliRoles",
        "DeleteSessionLambdaLogGroups",
        "DeleteWarehouseAdminSecret",
        "ReadWhatTheTargetsCheck",
        "StopHirestreamEmrApplications",
    ]
    (reads,) = [s for s in found if s["Sid"] == "ReadWhatTheTargetsCheck"]
    assert sorted(as_list(reads["Action"])) == sorted(READS)
