"""HirestreamCompute: an ARM64 application on ADR-0002's release that costs nothing idle."""

from typing import Any

from hirestream.versions import EMR_RELEASE_LABEL
from infra.config import (
    EMR_ACCOUNT_VCPU_QUOTA,
    EMR_IDLE_STOP_MINUTES,
    EMR_MAX_DISK_GB,
    EMR_MAX_MEMORY_GB,
    EMR_MAX_VCPU,
    PIPELINE_ROLE_PREFIX,
)
from infra.stacks.compute import READ_WRITE_PREFIXES
from infra.tests.conftest import as_list, joined, resources, statements, template

STACK = "HirestreamCompute"
WRITES = ("s3:PutObject", "s3:DeleteObject", "s3:Abort")


def test_application_runs_adr_0002_release_on_arm64(templates: dict[str, dict[str, Any]]) -> None:
    found = template(templates, STACK).find_resources("AWS::EMRServerless::Application")
    (properties,) = resources(found)
    assert properties["ReleaseLabel"] == EMR_RELEASE_LABEL
    assert properties["Architecture"] == "ARM64"
    assert properties["Type"] == "Spark"
    assert properties["AutoStartConfiguration"] == {"Enabled": True}
    assert properties["AutoStopConfiguration"] == {
        "Enabled": True,
        "IdleTimeoutMinutes": EMR_IDLE_STOP_MINUTES,
    }
    assert "InitialCapacity" not in properties  # nothing pre-initialized, nothing billed idle


def test_job_role_is_a_pipeline_role_for_this_application_only(
    templates: dict[str, dict[str, Any]],
) -> None:
    (role,) = resources(template(templates, STACK).find_resources("AWS::IAM::Role"))
    assert role["RoleName"] == f"{PIPELINE_ROLE_PREFIX}emr"
    (trust,) = role["AssumeRolePolicyDocument"]["Statement"]
    assert trust["Principal"] == {"Service": "emr-serverless.amazonaws.com"}
    assert trust["Condition"]["StringEquals"] == {"aws:SourceAccount": {"Ref": "AWS::AccountId"}}
    assert joined(trust["Condition"]["ArnLike"]["aws:SourceArn"]) == "{Spark.Arn}"


def test_job_role_writes_only_where_jobs_write(templates: dict[str, dict[str, Any]]) -> None:
    allowed = (*(f"/{p}" for p in READ_WRITE_PREFIXES), "/emr-logs/*")
    writing = [
        s
        for s in statements(templates, STACK)
        if any(a.startswith(WRITES) for a in as_list(s["Action"]))
    ]
    assert writing
    for statement in writing:
        assert statement["Effect"] == "Allow"
        # CDK puts the bucket itself in the same statement for its List and GetBucket actions;
        # object actions never match a bucket ARN, so only the object patterns matter.
        objects = [joined(r) for r in as_list(statement["Resource"]) if "/" in joined(r)]
        assert objects
        for resource in objects:
            assert resource.endswith(allowed), resource


def test_job_role_has_no_wildcard_actions(templates: dict[str, dict[str, Any]]) -> None:
    for statement in statements(templates, STACK):
        assert "*" not in as_list(statement["Action"])
        assert "s3:*" not in as_list(statement["Action"])


def test_capacity_stays_within_the_account_vcpu_quota(
    templates: dict[str, dict[str, Any]],
) -> None:
    found = template(templates, STACK).find_resources("AWS::EMRServerless::Application")
    (properties,) = resources(found)
    assert properties["MaximumCapacity"] == {
        "Cpu": f"{EMR_MAX_VCPU} vCPU",
        "Memory": f"{EMR_MAX_MEMORY_GB} GB",
        "Disk": f"{EMR_MAX_DISK_GB} GB",
    }
    assert EMR_MAX_VCPU <= EMR_ACCOUNT_VCPU_QUOTA  # ADR-0003 G9: a job above it would fail
