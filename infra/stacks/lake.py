"""HirestreamLake: the lake bucket and the artifacts bucket (SPEC §16)."""

from typing import Any

import aws_cdk as cdk
from aws_cdk import aws_iam as iam
from aws_cdk import aws_s3 as s3
from constructs import Construct

from infra.config import (
    LAKE_EXPIRING_PREFIXES,
    LAKE_EXPIRY_DAYS,
    LOADS_EXPIRY_DAYS,
    LOADS_PREFIX,
    PIPELINE_ROLE_PREFIX,
)


def _bucket(scope: Construct, construct_id: str, name: str) -> s3.Bucket:
    bucket = s3.Bucket(
        scope,
        construct_id,
        bucket_name=name,
        block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
        encryption=s3.BucketEncryption.S3_MANAGED,
        enforce_ssl=True,  # denies any request without TLS
        object_ownership=s3.ObjectOwnership.BUCKET_OWNER_ENFORCED,
        removal_policy=cdk.RemovalPolicy.DESTROY,
        auto_delete_objects=True,  # so `cdk destroy` can delete a bucket that holds objects
    )
    # S3A and the Parquet writers upload in parts; a killed job leaves parts that bill as storage.
    bucket.add_lifecycle_rule(
        id="abort-incomplete-uploads",
        abort_incomplete_multipart_upload_after=cdk.Duration.days(1),
    )
    return bucket


class LakeStack(cdk.Stack):
    def __init__(self, scope: Construct, construct_id: str, **kwargs: Any) -> None:
        super().__init__(scope, construct_id, **kwargs)
        suffix = f"{self.account}-{self.region}"
        # The name config/pipeline/cloud.yaml documents: s3a://hirestream-lake-<account>-<region>.
        self.lake_bucket = _bucket(self, "Lake", f"hirestream-lake-{suffix}")
        for prefix in LAKE_EXPIRING_PREFIXES:
            self.lake_bucket.add_lifecycle_rule(
                id=f"expire-{prefix.rstrip('/')}",
                prefix=prefix,
                expiration=cdk.Duration.days(LAKE_EXPIRY_DAYS),
            )
        self.lake_bucket.add_lifecycle_rule(
            id="expire-loads",
            prefix=LOADS_PREFIX,
            expiration=cdk.Duration.days(LOADS_EXPIRY_DAYS),
        )
        # Bronze holds the HRIS export's names and emails before silver hashes them, so only the
        # pipeline's roles may read it: not the admin user, not the GitHub deploy role.
        pipeline_roles = f"arn:{self.partition}:iam::{self.account}:role/{PIPELINE_ROLE_PREFIX}*"
        self.lake_bucket.add_to_resource_policy(
            iam.PolicyStatement(
                sid="BronzeReadableOnlyByPipelineRoles",
                effect=iam.Effect.DENY,
                principals=[iam.AnyPrincipal()],
                actions=["s3:GetObject", "s3:GetObjectVersion"],
                resources=[self.lake_bucket.arn_for_objects("bronze/*")],
                conditions={"ArnNotLike": {"aws:PrincipalArn": pipeline_roles}},
            )
        )
        # Job code (`hirestream cloud submit`, T4.3) and EMR Serverless logs.
        self.artifacts_bucket = _bucket(self, "Artifacts", f"hirestream-artifacts-{suffix}")

        cdk.CfnOutput(self, "LakeBucketName", value=self.lake_bucket.bucket_name)
        cdk.CfnOutput(self, "ArtifactsBucketName", value=self.artifacts_bucket.bucket_name)
