"""HirestreamGithubOidc: GitHub Actions' OIDC provider and the deploy role (SPEC §16, §17).

Deployed once from the laptop. `deploy.yml` and `destroy.yml` (T4.5) assume the role with a
short-lived token; no access key exists anywhere.
"""

from typing import Any

import aws_cdk as cdk
from aws_cdk import aws_iam as iam
from constructs import Construct

from infra.config import CDK_QUALIFIER, GITHUB_ENVIRONMENT, GITHUB_REPO

GITHUB_OIDC_HOST = "token.actions.githubusercontent.com"


class GithubOidcStack(cdk.Stack):
    def __init__(self, scope: Construct, construct_id: str, **kwargs: Any) -> None:
        super().__init__(scope, construct_id, **kwargs)
        # The native resource, not the custom-resource construct: no Lambda. IAM trusts
        # GitHub's certificate authority itself, so no thumbprint is pinned.
        provider = iam.OidcProviderNative(
            self,
            "Provider",
            url=f"https://{GITHUB_OIDC_HOST}",
            client_ids=["sts.amazonaws.com"],
        )
        self.deploy_role = iam.Role(
            self,
            "DeployRole",
            role_name="hirestream-github-deploy",
            description="GitHub Actions in the aws-demo environment deploy and destroy HireStream",
            max_session_duration=cdk.Duration.hours(1),
            assumed_by=iam.WebIdentityPrincipal(
                provider.oidc_provider_arn,
                conditions={
                    "StringEquals": {
                        f"{GITHUB_OIDC_HOST}:aud": "sts.amazonaws.com",
                        # Only jobs in the Environment that needs Shubh's approval; not any
                        # branch, pull request or fork.
                        f"{GITHUB_OIDC_HOST}:sub": (
                            f"repo:{GITHUB_REPO}:environment:{GITHUB_ENVIRONMENT}"
                        ),
                    }
                },
            ),
        )
        # Nothing but the bootstrap roles: CloudFormation does the work with their permissions.
        self.deploy_role.add_to_policy(
            iam.PolicyStatement(
                actions=["sts:AssumeRole"],
                resources=[
                    f"arn:{self.partition}:iam::{self.account}:role/"
                    f"cdk-{CDK_QUALIFIER}-*-role-{self.account}-{self.region}"
                ],
            )
        )

        cdk.CfnOutput(self, "DeployRoleArn", value=self.deploy_role.role_arn)
