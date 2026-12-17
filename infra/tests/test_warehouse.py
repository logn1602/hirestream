"""HirestreamWarehouse: a private workgroup in three isolated subnets, COPY reading gold only."""

from typing import Any

from infra.config import AVAILABILITY_ZONES, REDSHIFT_BASE_RPU, REDSHIFT_MAX_RPU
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


def test_copy_role_reads_gold_only(templates: dict[str, dict[str, Any]]) -> None:
    roles = resources(template(templates, STACK).find_resources("AWS::IAM::Role"))
    # The other role is CDK's, for the Lambda that empties the default security group's rules.
    trusts = [r["AssumeRolePolicyDocument"]["Statement"] for r in roles]
    principals = sorted(s["Principal"]["Service"] for found in trusts for s in found)
    assert principals == ["lambda.amazonaws.com", "redshift.amazonaws.com"]
    for statement in statements(templates, STACK):
        actions = as_list(statement["Action"])
        assert all(a.startswith(("s3:GetObject", "s3:GetBucket", "s3:List")) for a in actions)
        objects = [joined(r) for r in as_list(statement["Resource"]) if "/" in joined(r)]
        assert all(r.endswith("/gold/*") for r in objects), objects
