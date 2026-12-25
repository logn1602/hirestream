"""HirestreamLake: private, encrypted, TLS-only buckets. Only pipelines read bronze."""

from itertools import product
from typing import Any

from aws_cdk.assertions import Match

from infra.config import LAKE_EXPIRY_DAYS, PIPELINE_ROLE_PREFIX
from infra.tests.conftest import as_list, joined, resources, template
from infra.tests.policy import Request, denials, grants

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


def test_the_loads_manifests_expire_after_a_day(templates: dict[str, dict[str, Any]]) -> None:
    template(templates, STACK).has_resource_properties(
        "AWS::S3::Bucket",
        {
            "BucketName": Match.object_like(
                {"Fn::Join": ["", Match.array_with(["hirestream-lake-"])]}
            ),
            "LifecycleConfiguration": {
                "Rules": Match.array_with(
                    [Match.object_like({"Prefix": "loads/", "ExpirationInDays": 1})]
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
    assert pattern == f"arn:aws:iam::{{AWS::AccountId}}:role/{PIPELINE_ROLE_PREFIX}*"


# The destroy path (ADR-0059). `cdk destroy` deletes the stack with the bootstrap's
# CloudFormation execution role; before the bucket goes, the auto-delete custom resource's
# Lambda role empties it. The laptop's IAM user may need to empty or delete a bucket by hand. The
# bronze deny must stop only reads of objects, so none of them is ever refused.

ACCOUNT = "{AWS::AccountId}"
IAM_USER = f"arn:aws:iam::{ACCOUNT}:user/laptop-admin"
CFN_EXEC_ROLE = f"arn:aws:iam::{ACCOUNT}:role/cdk-hnb659fds-cfn-exec-role-{ACCOUNT}-us-east-1"
PIPELINE_ROLE = f"arn:aws:iam::{ACCOUNT}:role/{PIPELINE_ROLE_PREFIX}emr"

DESTROY_ACTIONS = (
    "s3:ListBucket",
    "s3:ListBucketVersions",
    "s3:GetBucketTagging",
    "s3:GetBucketPolicy",
    "s3:PutBucketPolicy",
    "s3:DeleteBucketPolicy",
    "s3:DeleteObject",
    "s3:DeleteObjectVersion",
    "s3:DeleteBucket",
)
"""Every call that empties and deletes a bucket, whoever makes it."""

AUTO_DELETE_CALLS = (
    "s3:GetBucketTagging",  # the handler empties only a bucket tagged for it
    "s3:GetBucketPolicy",
    "s3:PutBucketPolicy",  # it denies new objects while it empties the bucket
    "s3:ListBucketVersions",  # ListObjectVersions
    "s3:DeleteObject",  # DeleteObjects, for each key
    "s3:DeleteObjectVersion",
)
"""What `aws-cdk-lib`'s auto-delete-objects handler calls; it never reads an object."""


def _auto_delete_role(templates: dict[str, dict[str, Any]]) -> str:
    roles = template(templates, STACK).find_resources("AWS::IAM::Role")
    (logical_id,) = [k for k in roles if k.startswith("CustomS3AutoDeleteObjects")]
    return "{" + logical_id + ".Arn}"


def _lake(templates: dict[str, dict[str, Any]]) -> str:
    """The lake bucket's logical id."""
    buckets = template(templates, STACK).find_resources("AWS::S3::Bucket")
    (logical_id,) = [
        k for k, b in buckets.items() if "hirestream-lake-" in joined(b["Properties"]["BucketName"])
    ]
    return logical_id


def _targets(bucket: str) -> tuple[str, ...]:
    """The bucket and an object under each prefix that matters, as policy resources."""
    arn = "{" + bucket + ".Arn}"
    return (arn, f"{arn}/bronze/scheduling/part-0.jsonl.gz", f"{arn}/gold/fct/part-0.parquet")


def test_no_deny_stands_in_the_way_of_destroy(templates: dict[str, dict[str, Any]]) -> None:
    principals = (IAM_USER, CFN_EXEC_ROLE, _auto_delete_role(templates))
    for bucket, found in _policy_statements(templates).items():
        for principal, action, resource in product(principals, DESTROY_ACTIONS, _targets(bucket)):
            request = Request(principal, action, resource)
            assert denials(found, request) == [], request


def test_the_bronze_deny_refuses_only_reads_of_bronze_objects(
    templates: dict[str, dict[str, Any]],
) -> None:
    lake = _lake(templates)
    found = _policy_statements(templates)[lake]
    bucket, bronze, gold = _targets(lake)
    for principal in (IAM_USER, _auto_delete_role(templates)):
        for action in ("s3:GetObject", "s3:GetObjectVersion"):
            request = Request(principal, action, bronze)
            assert denials(found, request) == ["BronzeReadableOnlyByPipelineRoles"]
            assert denials(found, Request(principal, action, gold)) == []
            assert denials(found, Request(principal, action, bucket)) == []
    for action in ("s3:GetObject", "s3:GetObjectVersion"):
        assert denials(found, Request(PIPELINE_ROLE, action, bronze)) == []
    for action in ("s3:PutObject", "s3:ListBucket", "s3:DeleteObject"):
        assert denials(found, Request(IAM_USER, action, bronze)) == []


def test_requests_without_tls_are_refused_even_on_destroy(
    templates: dict[str, dict[str, Any]],
) -> None:
    for bucket, found in _policy_statements(templates).items():
        request = Request(IAM_USER, "s3:DeleteBucket", _targets(bucket)[0], secure_transport=False)
        assert denials(found, request) == ["0"]


def test_auto_delete_may_make_every_call_its_handler_makes(
    templates: dict[str, dict[str, Any]],
) -> None:
    role = _auto_delete_role(templates)
    for bucket, found in _policy_statements(templates).items():
        arn, *objects = _targets(bucket)
        for action in AUTO_DELETE_CALLS:
            on = objects if action.startswith("s3:DeleteObject") else [arn]
            for resource in on:
                assert grants(found, Request(role, action, resource)), (bucket, action, resource)
        assert not grants(found, Request(role, "s3:GetObject", objects[0]))


def test_auto_delete_runs_while_its_policy_and_tag_exist(
    templates: dict[str, dict[str, Any]],
) -> None:
    stack = template(templates, STACK)
    policies = stack.find_resources("AWS::S3::BucketPolicy")
    policy_of = {p["Properties"]["Bucket"]["Ref"]: k for k, p in policies.items()}
    buckets = stack.find_resources("AWS::S3::Bucket")
    customs = stack.find_resources("Custom::S3AutoDeleteObjects")
    assert len(customs) == len(buckets) == 2
    for custom in customs.values():
        bucket = custom["Properties"]["BucketName"]["Ref"]
        # Created after the policy, so deleted before it: the Allow outlives the emptying.
        assert policy_of[bucket] in custom["DependsOn"]
        tags = {t["Key"]: t["Value"] for t in buckets[bucket]["Properties"]["Tags"]}
        assert tags["aws-cdk:auto-delete-objects"] == "true"
