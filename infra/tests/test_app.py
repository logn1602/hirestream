"""Rules every stack keeps (SPEC §16): tags, nothing retained, no NAT, nothing account-specific."""

import json
import re
from typing import Any

from infra.config import REGION, TAGS
from infra.tests.conftest import STACKS

BILLABLE_TYPES = {
    "AWS::S3::Bucket",
    "AWS::Kinesis::Stream",
    "AWS::KinesisFirehose::DeliveryStream",
    "AWS::EMRServerless::Application",
    "AWS::RedshiftServerless::Namespace",
    "AWS::RedshiftServerless::Workgroup",
    "AWS::SNS::Topic",
    "AWS::EC2::VPC",
}
"""Resource types that cost money or hold data: each must carry the tags."""


def _tags(properties: dict[str, Any]) -> dict[str, str]:
    tags = properties.get("Tags", [])
    if isinstance(tags, dict):
        return {str(k): str(v) for k, v in tags.items()}
    return {t["Key"]: t["Value"] for t in tags}


def test_the_six_stacks_of_spec_16(manifest: dict[str, Any]) -> None:
    stacks = {
        k for k, v in manifest["artifacts"].items() if v["type"] == "aws:cloudformation:stack"
    }
    assert stacks == set(STACKS)


def test_synth_needs_no_lookups_and_no_account(manifest: dict[str, Any]) -> None:
    # A lookup would leave "missing" context for the CLI to fill in with credentials.
    assert "missing" not in manifest
    for name in STACKS:
        assert manifest["artifacts"][name]["environment"] == f"aws://unknown-account/{REGION}"


def test_every_resource_goes_with_its_stack(templates: dict[str, dict[str, Any]]) -> None:
    for name, template in templates.items():
        for logical_id, resource in template["Resources"].items():
            assert resource.get("DeletionPolicy") == "Delete", (name, logical_id)
            assert resource.get("UpdateReplacePolicy", "Delete") == "Delete", (name, logical_id)


def test_tagged_resources_carry_project_owner_and_env(
    templates: dict[str, dict[str, Any]],
) -> None:
    seen = set()
    for name, template in templates.items():
        for logical_id, resource in template["Resources"].items():
            properties = resource.get("Properties", {})
            if resource["Type"] in BILLABLE_TYPES:
                seen.add(resource["Type"])
                assert "Tags" in properties, (name, logical_id)
            if "Tags" in properties:
                assert TAGS.items() <= _tags(properties).items(), (name, logical_id)
    assert seen == BILLABLE_TYPES


def test_nothing_that_bills_by_the_hour_while_idle(templates: dict[str, dict[str, Any]]) -> None:
    # NAT gateways, Elastic IPs and interface endpoints bill every hour they exist; a
    # customer-managed KMS key bills every month (COST.md, ADR-0059).
    banned = {"AWS::EC2::NatGateway", "AWS::EC2::InternetGateway", "AWS::EC2::EIP", "AWS::KMS::Key"}
    for name, template in templates.items():
        resources = template["Resources"].values()
        assert not banned & {r["Type"] for r in resources}, name
        endpoints = [r for r in resources if r["Type"] == "AWS::EC2::VPCEndpoint"]
        assert all(e["Properties"]["VpcEndpointType"] == "Gateway" for e in endpoints), name


def test_templates_hold_no_account_id_or_email(templates: dict[str, dict[str, Any]]) -> None:
    for name, template in templates.items():
        text = json.dumps(template)
        assert not re.search(r"\b\d{12}\b", text), name
        assert not re.search(r"[\w.+-]+@[\w-]+\.[\w.]+", text), name
