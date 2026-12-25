"""HirestreamGithubOidc: GitHub Actions' OIDC provider and the deploy role (SPEC §16, §17).

Deployed once from the laptop, never from a workflow: a workflow that could deploy this stack could
rewrite the trust that lets it in. `deploy.yml` and `destroy.yml` assume the role with a short-lived
token (ADR-0063); no access key exists anywhere.
"""

from typing import Any, Final

import aws_cdk as cdk
from aws_cdk import aws_iam as iam
from constructs import Construct

from infra.config import (
    CDK_CLI_ROLES,
    CDK_QUALIFIER,
    GITHUB_DEPLOY_ROLE,
    GITHUB_ENVIRONMENT,
    GITHUB_SUBJECT_REPO,
    REDSHIFT_ADMIN_SECRET,
    SESSION_STACKS,
    TAGS,
)

GITHUB_OIDC_HOST = "token.actions.githubusercontent.com"

READS: Final = (
    "budgets:ViewBudget",
    "cloudformation:DescribeStacks",
    "cloudformation:ListStacks",
    "ec2:DescribeAddresses",
    "ec2:DescribeNatGateways",
    "ec2:DescribeRegions",
    "ec2:DescribeSecurityGroups",
    "ec2:DescribeSubnets",
    "ec2:DescribeVpcEndpoints",
    "ec2:DescribeVpcs",
    "emr-serverless:GetApplication",
    "emr-serverless:ListApplications",
    "firehose:ListDeliveryStreams",
    "kinesis:ListStreams",
    "logs:DescribeLogGroups",
    "redshift-serverless:ListNamespaces",
    "redshift-serverless:ListSnapshots",
    "redshift-serverless:ListWorkgroups",
    "secretsmanager:ListSecrets",
    "tag:GetResources",
)
"""What `make cloud-deploy`, `make cloud-destroy`'s scripts and `aws-status` read with the caller's
own credentials: names, states, tags and budgets, in every Region, and never data. Not AWS's
ReadOnlyAccess: its `ssm:Get*` would let the role decrypt the PII salt with the account's
`aws/ssm` key."""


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
            role_name=GITHUB_DEPLOY_ROLE,
            description="GitHub Actions in the aws-demo environment deploy and destroy HireStream",
            max_session_duration=cdk.Duration.hours(1),
            assumed_by=iam.WebIdentityPrincipal(
                provider.oidc_provider_arn,
                conditions={
                    "StringEquals": {
                        f"{GITHUB_OIDC_HOST}:aud": "sts.amazonaws.com",
                        # Only jobs in the Environment that needs the owner's approval; not any
                        # branch, pull request or fork. In GitHub's immutable form, with the
                        # ids: the form without them never matches this repository's tokens.
                        f"{GITHUB_OIDC_HOST}:sub": (
                            f"repo:{GITHUB_SUBJECT_REPO}:environment:{GITHUB_ENVIRONMENT}"
                        ),
                    }
                },
            ),
        )
        here = f"{self.region}:{self.account}"
        # CloudFormation does the work, with the bootstrap roles' permissions: only the two the
        # CLI assumes, of this app's qualifier.
        self.deploy_role.add_to_policy(
            iam.PolicyStatement(
                sid="AssumeCdkCliRoles",
                actions=["sts:AssumeRole"],
                resources=[
                    f"arn:{self.partition}:iam::{self.account}:role/"
                    f"cdk-{CDK_QUALIFIER}-{name}-role-{self.account}-{self.region}"
                    for name in CDK_CLI_ROLES
                ],
            )
        )
        self.deploy_role.add_to_policy(
            iam.PolicyStatement(sid="ReadWhatTheTargetsCheck", actions=list(READS), resources=["*"])
        )
        # infra/stop-emr.sh: CloudFormation can't delete a started application (T4.3b). Only an
        # application tagged as HireStream's, as every resource of the app is.
        self.deploy_role.add_to_policy(
            iam.PolicyStatement(
                sid="StopHirestreamEmrApplications",
                actions=["emr-serverless:StopApplication"],
                resources=[f"arn:{self.partition}:emr-serverless:{here}:/applications/*"],
                conditions={"StringEquals": {"aws:ResourceTag/project": TAGS["project"]}},
            )
        )
        # infra/sweep-logs.sh: the log groups a session stack's Lambdas made at run time, which
        # outlive the stack. Never a persistent stack's.
        self.deploy_role.add_to_policy(
            iam.PolicyStatement(
                sid="DeleteSessionLambdaLogGroups",
                actions=["logs:DeleteLogGroup"],
                resources=[
                    f"arn:{self.partition}:logs:{here}:log-group:/aws/lambda/{stack}-*"
                    for stack in SESSION_STACKS
                ],
            )
        )
        # infra/sweep-secrets.sh: the warehouse's admin secret, if Redshift left it. Secrets
        # Manager ends the ARN with a hyphen and six random characters: `??????` matches them and
        # nothing longer, where `*` would also match any secret whose name merely starts the same.
        self.deploy_role.add_to_policy(
            iam.PolicyStatement(
                sid="DeleteWarehouseAdminSecret",
                actions=["secretsmanager:DeleteSecret"],
                resources=[
                    f"arn:{self.partition}:secretsmanager:{here}:secret:"
                    f"{REDSHIFT_ADMIN_SECRET}-??????"
                ],
            )
        )

        cdk.CfnOutput(self, "DeployRoleArn", value=self.deploy_role.role_arn)
