"""The Deny evaluator the destroy-path tests rely on: it must catch a deny that would block them."""

from typing import Any

import pytest

from infra.tests.policy import Request, denials, grants

BUCKET = "{Lake.Arn}"
USER = "arn:aws:iam::{AWS::AccountId}:user/someone"
DELETE = Request(USER, "s3:DeleteObject", f"{BUCKET}/bronze/a.jsonl.gz")


def _deny(**fields: Any) -> dict[str, Any]:
    return {"Effect": "Deny", "Principal": {"AWS": "*"}, "Resource": f"{BUCKET}/*", **fields}


@pytest.mark.parametrize("action", ["s3:*", "s3:Delete*", "S3:DELETEOBJECT", "s3:DeleteObject"])
def test_action_wildcards_and_case_are_matched(action: str) -> None:
    assert denials([_deny(Sid="Wide", Action=action)], DELETE) == ["Wide"]


def test_a_deny_on_other_actions_or_resources_does_not_apply() -> None:
    narrow = [
        _deny(Action="s3:GetObject"),
        _deny(Action="s3:DeleteObject", Resource=f"{BUCKET}/gold/*"),
    ]
    assert denials(narrow, DELETE) == []


def test_conditions_decide() -> None:
    except_pipelines = {
        "ArnNotLike": {"aws:PrincipalArn": "arn:aws:iam::{AWS::AccountId}:role/pipeline-*"}
    }
    statement = _deny(Action="s3:*", Condition=except_pipelines)
    assert denials([statement], DELETE) == ["0"]
    pipeline = Request(
        "arn:aws:iam::{AWS::AccountId}:role/pipeline-emr", DELETE.action, DELETE.resource
    )
    assert denials([statement], pipeline) == []
    tls = _deny(Action="s3:*", Condition={"Bool": {"aws:SecureTransport": "false"}})
    assert denials([tls], DELETE) == []
    plain = Request(USER, DELETE.action, DELETE.resource, secure_transport=False)
    assert denials([tls], plain) == ["0"]


def test_a_service_principal_is_not_a_user() -> None:
    statement = {**_deny(Action="s3:*"), "Principal": {"Service": "lambda.amazonaws.com"}}
    assert denials([statement], DELETE) == []


def test_grants_read_allow_statements() -> None:
    allow = {
        "Effect": "Allow",
        "Principal": {"AWS": USER},
        "Action": "s3:List*",
        "Resource": BUCKET,
    }
    assert grants([allow], Request(USER, "s3:ListBucketVersions", BUCKET)) == ["0"]
    assert grants([allow], Request(USER, "s3:DeleteBucket", BUCKET)) == []


@pytest.mark.parametrize(
    "statement",
    [
        _deny(NotAction="s3:GetObject"),
        {**_deny(Action="s3:*"), "Principal": {"Federated": "x"}},
        _deny(Action="s3:*", Condition={"IpAddress": {"aws:SourceIp": "10.0.0.0/8"}}),
        _deny(Action="s3:*", Condition={"StringEquals": {"aws:PrincipalTag/team": "x"}}),
    ],
)
def test_what_it_does_not_model_raises(statement: dict[str, Any]) -> None:
    with pytest.raises((NotImplementedError, KeyError)):
        denials([statement], DELETE)


def test_an_identity_statement_applies_to_whoever_holds_it() -> None:
    allow = {"Effect": "Allow", "Action": "logs:DeleteLogGroup", "Resource": "arn:aws:logs:*"}
    assert grants([allow], Request(USER, "logs:DeleteLogGroup", "arn:aws:logs:us-east-1:x")) == [
        "0"
    ]


def test_a_resource_tag_condition_reads_the_resource_tags() -> None:
    allow = {
        "Effect": "Allow",
        "Action": "emr-serverless:StopApplication",
        "Resource": "*",
        "Condition": {"StringEquals": {"aws:ResourceTag/project": "hirestream"}},
    }
    stop = "emr-serverless:StopApplication"
    assert grants([allow], Request(USER, stop, "app", tags={"project": "hirestream"})) == ["0"]
    assert grants([allow], Request(USER, stop, "app", tags={"project": "other"})) == []
    # IAM: a tag the resource doesn't carry matches no value.
    assert grants([allow], Request(USER, stop, "app")) == []
    # Where a missing tag would make a negated test hold, the evaluator refuses to guess.
    negated = {**allow, "Condition": {"StringNotLike": {"aws:ResourceTag/project": "x"}}}
    with pytest.raises(KeyError):
        grants([negated], Request(USER, stop, "app"))
