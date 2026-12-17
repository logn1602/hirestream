"""HirestreamLake: private, encrypted, TLS-only buckets. Only pipelines read bronze."""

from typing import Any

from aws_cdk.assertions import Match

from infra.config import LAKE_EXPIRY_DAYS, PIPELINE_ROLE_PREFIX
from infra.tests.conftest import as_list, joined, resources, template

STACK = "HirestreamLake"


def _policy_statements(templates: dict[str, dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """Bucket policy statements by the bucket's logical id."""
    found = template(templates, STACK).find_resources("AWS::S3::BucketPolicy")
    return {p["Bucket"]["Ref"]: p["PolicyDocument"]["Statement"] for p in resources(found)}


def test_both_buckets_are_private_and_encrypted(templates: dict[str, dict[str, Any]]) -> None:
    stack = template(templates, STACK)
    stack.resource_count_is("AWS::S3::Bucket", 2)
    for properties in resources(stack.find_resources("AWS::S3::Bucket")):
        assert properties["PublicAccessBlockConfiguration"] == {
            "BlockPublicAcls": True,
            "BlockPublicPolicy": True,
            "IgnorePublicAcls": True,
            "RestrictPublicBuckets": True,
        }
        rule = properties["BucketEncryption"]["ServerSideEncryptionConfiguration"][0]
        assert rule["ServerSideEncryptionByDefault"] == {"SSEAlgorithm": "AES256"}
        assert properties["OwnershipControls"]["Rules"] == [
            {"ObjectOwnership": "BucketOwnerEnforced"}
        ]


def test_both_buckets_refuse_requests_without_tls(templates: dict[str, dict[str, Any]]) -> None:
    by_bucket = _policy_statements(templates)
    assert len(by_bucket) == 2
    for found in by_bucket.values():
        assert any(
            s["Effect"] == "Deny"
            and s["Condition"] == {"Bool": {"aws:SecureTransport": "false"}}
            and s["Principal"] == {"AWS": "*"}
            for s in found
        )


def test_lake_is_named_as_the_cloud_config_expects(templates: dict[str, dict[str, Any]]) -> None:
    names = [
        joined(p["BucketName"])
        for p in resources(template(templates, STACK).find_resources("AWS::S3::Bucket"))
    ]
    assert sorted(names) == [
        "hirestream-artifacts-{AWS::AccountId}-us-east-1",
        "hirestream-lake-{AWS::AccountId}-us-east-1",
    ]


def test_bronze_and_quarantine_expire_after_30_days(templates: dict[str, dict[str, Any]]) -> None:
    template(templates, STACK).has_resource_properties(
        "AWS::S3::Bucket",
        {
            "BucketName": Match.object_like(
                {"Fn::Join": ["", Match.array_with(["hirestream-lake-"])]}
            ),
            "LifecycleConfiguration": {
                "Rules": Match.array_with(
                    [
                        Match.object_like(
                            {
                                "Prefix": prefix,
                                "ExpirationInDays": LAKE_EXPIRY_DAYS,
                                "Status": "Enabled",
                            }
                        )
                        for prefix in ("bronze/", "quarantine/")
                    ]
                )
            },
        },
    )


def test_incomplete_uploads_are_aborted(templates: dict[str, dict[str, Any]]) -> None:
    for properties in resources(template(templates, STACK).find_resources("AWS::S3::Bucket")):
        rules = properties["LifecycleConfiguration"]["Rules"]
        assert {
            "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 1},
            "Status": "Enabled",
        }.items() <= next(r for r in rules if "AbortIncompleteMultipartUpload" in r).items()


def test_only_pipeline_roles_may_read_bronze(templates: dict[str, dict[str, Any]]) -> None:
    denials = [
        s
        for found in _policy_statements(templates).values()
        for s in found
        if s.get("Sid") == "BronzeReadableOnlyByPipelineRoles"
    ]
    assert len(denials) == 1
    deny = denials[0]
    assert deny["Effect"] == "Deny"
    assert deny["Principal"] == {"AWS": "*"}
    assert set(as_list(deny["Action"])) == {"s3:GetObject", "s3:GetObjectVersion"}
    assert joined(deny["Resource"]).endswith("/bronze/*")
    pattern = joined(deny["Condition"]["ArnNotLike"]["aws:PrincipalArn"])
    assert pattern == f"arn:{{AWS::Partition}}:iam::{{AWS::AccountId}}:role/{PIPELINE_ROLE_PREFIX}*"
