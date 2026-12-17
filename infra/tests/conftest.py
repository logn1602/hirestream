"""One synth of the whole app per test session; each test reads a stack's template."""

import json
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Template
from aws_cdk.cx_api import CloudAssembly

from infra.app import build

STACKS = (
    "HirestreamGithubOidc",
    "HirestreamLake",
    "HirestreamStreaming",
    "HirestreamCompute",
    "HirestreamWarehouse",
    "HirestreamMonitoring",
)


CDK_JSON = Path(__file__).parents[1] / "cdk.json"


@pytest.fixture(scope="session")
def assembly(tmp_path_factory: pytest.TempPathFactory) -> CloudAssembly:
    # The feature flags `cdk synth` reads from cdk.json, so the tests check the same templates
    # (cross-stack references, for one, differ without them).
    context = json.loads(CDK_JSON.read_text())["context"]
    outdir = tmp_path_factory.mktemp("cdk.out")
    return build(cdk.App(outdir=str(outdir), context=context)).synth()


@pytest.fixture(scope="session")
def templates(assembly: CloudAssembly) -> dict[str, dict[str, Any]]:
    return {name: assembly.get_stack_by_name(name).template for name in STACKS}


@pytest.fixture(scope="session")
def manifest(assembly: CloudAssembly) -> dict[str, Any]:
    found: dict[str, Any] = json.loads((Path(assembly.directory) / "manifest.json").read_text())
    return found


def template(templates: Mapping[str, dict[str, Any]], stack: str) -> Template:
    return Template.from_json(templates[stack])


def resources(found: Mapping[str, Any]) -> Iterator[dict[str, Any]]:
    """The properties of each resource `Template.find_resources` returned."""
    for resource in found.values():
        yield resource.get("Properties", {})


def statements(
    templates: Mapping[str, dict[str, Any]], stack: str, *, role: str = ""
) -> list[dict[str, Any]]:
    """Every statement of every identity policy in a stack, or of those attached to the roles
    whose logical ids start with `role`."""
    policies = template(templates, stack).find_resources("AWS::IAM::Policy")
    return [
        s
        for p in resources(policies)
        if not role or any(r.get("Ref", "").startswith(role) for r in p.get("Roles", []))
        for s in p["PolicyDocument"]["Statement"]
    ]


def as_list(value: Any) -> list[Any]:
    return value if isinstance(value, list) else [value]


def joined(value: Any) -> str:
    """A resource ARN as text, with each CloudFormation token written as {Ref} or {Fn}."""
    if isinstance(value, str):
        return value
    if isinstance(value, dict) and "Fn::Join" in value:
        return "".join(joined(part) for part in value["Fn::Join"][1])
    if isinstance(value, dict) and "Ref" in value:
        return "{" + str(value["Ref"]) + "}"
    if isinstance(value, dict) and "Fn::GetAtt" in value:
        return "{" + ".".join(value["Fn::GetAtt"]) + "}"
    if isinstance(value, dict) and "Fn::GetStackOutput" in value:
        return "{" + str(value["Fn::GetStackOutput"]["StackName"]) + "}"  # another stack's output
    return json.dumps(value)
