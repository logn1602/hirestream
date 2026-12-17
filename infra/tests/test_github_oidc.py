"""HirestreamGithubOidc: only the aws-demo Environment's jobs, only the CDK bootstrap roles."""

from typing import Any

from infra.config import CDK_QUALIFIER
from infra.tests.conftest import as_list, joined, resources, statements, template

STACK = "HirestreamGithubOidc"


def test_provider_trusts_github_for_sts(templates: dict[str, dict[str, Any]]) -> None:
    (provider,) = resources(template(templates, STACK).find_resources("AWS::IAM::OIDCProvider"))
    assert provider["Url"] == "https://token.actions.githubusercontent.com"
    assert provider["ClientIdList"] == ["sts.amazonaws.com"]


def test_only_the_aws_demo_environment_may_assume_the_role(
    templates: dict[str, dict[str, Any]],
) -> None:
    (role,) = resources(template(templates, STACK).find_resources("AWS::IAM::Role"))
    assert role["MaxSessionDuration"] == 3600
    (trust,) = role["AssumeRolePolicyDocument"]["Statement"]
    assert trust["Action"] == "sts:AssumeRoleWithWebIdentity"
    # An exact match: a StringLike with a wildcard would let any branch or PR in.
    assert set(trust["Condition"]) == {"StringEquals"}
    assert trust["Condition"]["StringEquals"] == {
        "token.actions.githubusercontent.com:aud": "sts.amazonaws.com",
        "token.actions.githubusercontent.com:sub": "repo:logn1602/hirestream:environment:aws-demo",
    }


def test_deploy_role_may_only_assume_the_bootstrap_roles(
    templates: dict[str, dict[str, Any]],
) -> None:
    (statement,) = statements(templates, STACK)
    assert as_list(statement["Action"]) == ["sts:AssumeRole"]
    assert joined(statement["Resource"]) == (
        f"arn:{{AWS::Partition}}:iam::{{AWS::AccountId}}:role/"
        f"cdk-{CDK_QUALIFIER}-*-role-{{AWS::AccountId}}-us-east-1"
    )
