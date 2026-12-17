"""The PII salt stays out of CloudFormation (ADR-0060). `make cloud-salt` writes it to SSM from
`.env`; CDK only lets the job role read that one parameter."""

import json
from pathlib import Path
from typing import Any

import aws_cdk as cdk
import pytest

from infra.app import build
from infra.config import PII_SALT_PARAMETER, REGION
from infra.tests.conftest import CDK_JSON, STACKS, as_list, joined, statements, template

SENTINEL = "salt-sentinel-7f3a9c1e5b2d4086a1c3e5f7b9d0c2e4"


def test_no_stack_creates_an_ssm_parameter(templates: dict[str, dict[str, Any]]) -> None:
    for stack in STACKS:
        assert not template(templates, stack).find_resources("AWS::SSM::Parameter"), stack


def test_the_salt_from_the_environment_reaches_no_template_or_asset(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A synth with the salt in the environment, as `make cloud-deploy` runs beside `.env`:
    the value appears in no file of the cloud assembly, templates and Lambda assets alike."""
    monkeypatch.setenv("HIRESTREAM_PII_SALT", SENTINEL)
    context = json.loads(CDK_JSON.read_text())["context"]
    assembly = build(cdk.App(outdir=str(tmp_path), context=context)).synth()
    files = [p for p in Path(assembly.directory).rglob("*") if p.is_file()]
    assert any(p.name.endswith(".template.json") for p in files)
    for path in files:
        assert SENTINEL.encode() not in path.read_bytes(), path


def test_the_job_role_may_read_only_the_salt_parameter(
    templates: dict[str, dict[str, Any]],
) -> None:
    found = []
    for stack in STACKS:
        for statement in statements(templates, stack):
            actions = as_list(statement["Action"])
            if any(a.startswith(("ssm:", "kms:")) for a in actions):
                found.append((stack, statement))
    assert len(found) == 1, found
    stack, statement = found[0]
    assert stack == "HirestreamCompute"
    assert statement["Sid"] == "ReadThePiiSalt"
    assert (statement["Effect"], statement["Action"]) == ("Allow", "ssm:GetParameter")
    expected = f"arn:aws:ssm:{REGION}:{{AWS::AccountId}}:parameter{PII_SALT_PARAMETER}"
    assert joined(statement["Resource"]) == expected
    assert statement in statements(templates, stack, role="JobRole")
