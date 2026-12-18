"""HirestreamWarehouse: a private workgroup in three isolated subnets, COPY reading gold and the
load's manifests only."""

import json
from typing import Any

from infra.config import (
    AVAILABILITY_ZONES,
    REDSHIFT_BASE_RPU,
    REDSHIFT_DAILY_RPU_HOURS,
    REDSHIFT_MAX_RPU,
)
from infra.tests.conftest import as_list, joined, resources, statements, template

STACK = "HirestreamWarehouse"


def test_three_isolated_subnets_and_an_s3_gateway(templates: dict[str, dict[str, Any]]) -> None:
    stack = template(templates, STACK)
    subnets = list(resources(stack.find_resources("AWS::EC2::Subnet")))
    assert sorted(s["AvailabilityZone"] for s in subnets) == list(AVAILABILITY_ZONES)
    assert not any(s.get("MapPublicIpOnLaunch") for s in subnets)
    (endpoint,) = resources(stack.find_resources("AWS::EC2::VPCEndpoint"))
    assert endpoint["VpcEndpointType"] == "Gateway"
    assert "s3" in joined(endpoint["ServiceName"])


def test_workgroup_is_private_at_4_to_8_rpu(templates: dict[str, dict[str, Any]]) -> None:
    stack = template(templates, STACK)
    (workgroup,) = resources(stack.find_resources("AWS::RedshiftServerless::Workgroup"))
    assert workgroup["PubliclyAccessible"] is False
    assert workgroup["BaseCapacity"] == REDSHIFT_BASE_RPU
    assert workgroup["MaxCapacity"] == REDSHIFT_MAX_RPU
    assert workgroup["EnhancedVpcRouting"] is True
    assert len(workgroup["SubnetIds"]) == len(AVAILABILITY_ZONES)


def test_no_inbound_rule_reaches_the_workgroup(templates: dict[str, dict[str, Any]]) -> None:
    stack = template(templates, STACK)
    stack.resource_count_is("AWS::EC2::SecurityGroupIngress", 0)
    for group in resources(stack.find_resources("AWS::EC2::SecurityGroup")):
        assert "SecurityGroupIngress" not in group


def test_redshift_manages_the_admin_password(templates: dict[str, dict[str, Any]]) -> None:
    found = template(templates, STACK).find_resources("AWS::RedshiftServerless::Namespace")
    (namespace,) = resources(found)
    assert namespace["ManageAdminPassword"] is True
    assert "AdminUserPassword" not in namespace


def test_copy_role_reads_gold_and_the_loads_manifests_only(
    templates: dict[str, dict[str, Any]],
) -> None:
    roles = resources(template(templates, STACK).find_resources("AWS::IAM::Role"))
    # The other two are CDK's, for the Lambdas that empty the default security group's rules and
    # manage the usage limit.
    trusts = [r["AssumeRolePolicyDocument"]["Statement"] for r in roles]
    principals = sorted(s["Principal"]["Service"] for found in trusts for s in found)
    assert principals == ["lambda.amazonaws.com", "lambda.amazonaws.com", "redshift.amazonaws.com"]
    found = statements(templates, STACK, role="CopyRole")
    assert found
    for statement in found:
        actions = as_list(statement["Action"])
        assert all(a.startswith(("s3:GetObject", "s3:GetBucket", "s3:List")) for a in actions)
        objects = [joined(r) for r in as_list(statement["Resource"]) if "/" in joined(r)]
        assert all(r.endswith(("/gold/*", "/loads/*")) for r in objects), objects
    read = {joined(r) for s in found for r in as_list(s["Resource"]) if "/" in joined(r)}
    assert {r.rpartition("/")[0].rpartition("/")[2] for r in read} == {"gold", "loads"}


def test_the_load_finds_the_database_through_the_outputs(
    templates: dict[str, dict[str, Any]],
) -> None:
    outputs = template(templates, STACK).find_outputs("*")
    assert {"WorkgroupName", "NamespaceName", "DatabaseName", "CopyRoleArn"} <= set(outputs)
    assert outputs["DatabaseName"]["Value"] == "hirestream"


def _calls(templates: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """The usage limit's API call for each lifecycle event, tokens written as {LogicalId.Attr}."""
    found = template(templates, STACK).find_resources("Custom::AWS")
    (properties,) = resources(found)
    return {
        event: json.loads(joined(properties[event])) for event in ("Create", "Update", "Delete")
    }


def test_a_daily_usage_limit_stops_queries(templates: dict[str, dict[str, Any]]) -> None:
    calls = _calls(templates)
    create = calls["Create"]
    assert (create["service"], create["action"]) == ("redshift-serverless", "createUsageLimit")
    assert create["parameters"] == {
        "resourceArn": "{Workgroup.Workgroup.WorkgroupArn}",
        "usageType": "serverless-compute",
        "period": "daily",
        "amount": REDSHIFT_DAILY_RPU_HOURS,
        "breachAction": "deactivate",
    }
    assert create["physicalResourceId"] == {"responsePath": "usageLimit.usageLimitId"}
    update = calls["Update"]
    assert update["action"] == "updateUsageLimit"
    assert update["parameters"]["amount"] == REDSHIFT_DAILY_RPU_HOURS
    assert update["parameters"]["breachAction"] == "deactivate"
    delete = calls["Delete"]
    assert delete["action"] == "deleteUsageLimit"
    assert delete["parameters"] == {"usageLimitId": "PHYSICAL:RESOURCEID:"}


def test_usage_limit_custom_resource_may_only_manage_usage_limits(
    templates: dict[str, dict[str, Any]],
) -> None:
    custom = [
        s for s in statements(templates, STACK) if any(":" in a for a in as_list(s["Action"]))
    ]
    managing = [s for s in custom if not as_list(s["Action"])[0].startswith("s3:")]
    assert managing
    for statement in managing:
        assert set(as_list(statement["Action"])) == {
            "redshift-serverless:CreateUsageLimit",
            "redshift-serverless:UpdateUsageLimit",
            "redshift-serverless:DeleteUsageLimit",
        }
        assert sorted(joined(r) for r in as_list(statement["Resource"])) == [
            "arn:aws:redshift-serverless:us-east-1:{AWS::AccountId}:usagelimit/*",
            "{Workgroup.Workgroup.WorkgroupArn}",
        ]
