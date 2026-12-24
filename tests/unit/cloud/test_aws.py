from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any

import boto3
import pytest
from botocore.exceptions import MissingDependencyException
from botocore.stub import Stubber

from hirestream.cloud import aws
from hirestream.cloud.aws import CloudError, Deployment
from tests.unit.cloud.conftest import DEPLOYMENT
from tests.unit.cloud.test_streams import STREAMING

if TYPE_CHECKING:
    from mypy_boto3_cloudformation import CloudFormationClient


@pytest.fixture
def stubbed(fake_aws: None) -> Iterator[tuple["CloudFormationClient", Stubber]]:
    client = boto3.client("cloudformation", region_name="us-east-1")
    with Stubber(client) as stubber:
        yield client, stubber
        stubber.assert_no_pending_responses()


def stack(name: str, outputs: dict[str, str], status: str = "CREATE_COMPLETE") -> dict[str, Any]:
    return {
        "Stacks": [
            {
                "StackName": name,
                "StackStatus": status,
                "CreationTime": "2026-12-18T00:00:00Z",
                "Outputs": [{"OutputKey": k, "OutputValue": v} for k, v in outputs.items()],
            }
        ]
    }


LAKE = {
    "LakeBucketName": DEPLOYMENT.lake_bucket,
    "ArtifactsBucketName": "hirestream-artifacts-test",
}
COMPUTE = {"ApplicationId": "00app", "JobRoleArn": DEPLOYMENT.job_role_arn}


def test_the_deployment_comes_from_the_stacks_outputs(
    stubbed: tuple["CloudFormationClient", Stubber],
) -> None:
    client, stubber = stubbed
    stubber.add_response(
        "describe_stacks", stack("HirestreamLake", LAKE), {"StackName": "HirestreamLake"}
    )
    stubber.add_response(
        "describe_stacks",
        stack("HirestreamCompute", COMPUTE, "UPDATE_ROLLBACK_COMPLETE"),  # the last good state
        {"StackName": "HirestreamCompute"},
    )
    found = aws.resolve(client)
    assert found == DEPLOYMENT
    assert found.lake_root == "s3a://hirestream-lake-test"
    assert found.job_role_name == "hirestream-pipeline-emr"


WAREHOUSE = {
    "WorkgroupName": "hirestream",
    "NamespaceName": "hirestream",
    "DatabaseName": "hirestream",
    "CopyRoleArn": "arn:aws:iam::000000000000:role/copy",
}
SECRET = "arn:aws:secretsmanager:us-east-1:000000000000:secret:redshift!hirestream-admin-ab12"


def serverless(namespace: dict[str, Any]) -> Any:
    """A redshift-serverless client whose GetNamespace returns `namespace`."""
    client = boto3.client("redshift-serverless", region_name="us-east-1")
    stubber = Stubber(client)
    stubber.add_response("get_namespace", {"namespace": namespace}, {"namespaceName": "hirestream"})
    stubber.activate()
    return client


def test_the_warehouse_needs_the_lake_and_the_warehouse_but_not_compute(
    stubbed: tuple["CloudFormationClient", Stubber],
) -> None:
    client, stubber = stubbed
    stubber.add_response(
        "describe_stacks", stack("HirestreamLake", LAKE), {"StackName": "HirestreamLake"}
    )
    stubber.add_response(
        "describe_stacks",
        stack("HirestreamWarehouse", WAREHOUSE),
        {"StackName": "HirestreamWarehouse"},
    )
    found = aws.resolve_warehouse(client, serverless({"adminPasswordSecretArn": SECRET}))
    assert found == aws.WarehouseDeployment(
        lake_bucket=DEPLOYMENT.lake_bucket,
        workgroup="hirestream",
        namespace="hirestream",
        database="hirestream",
        copy_role_arn=WAREHOUSE["CopyRoleArn"],
        secret_arn=SECRET,
    )


def test_the_streams_come_with_the_firehoses_that_deliver_them(
    stubbed: tuple["CloudFormationClient", Stubber],
) -> None:
    client, stubber = stubbed
    names = {
        "SchedulingStreamName": "interview-events",
        "SchedulingDeliveryStreamName": "scheduling-to-bronze",
        "JobboardStreamName": "jobboard-events",
        "JobboardDeliveryStreamName": "jobboard-to-bronze",
    }
    for name, outputs in (("HirestreamLake", LAKE), ("HirestreamStreaming", names)):
        stubber.add_response("describe_stacks", stack(name, outputs), {"StackName": name})
    assert aws.resolve_streaming(client) == STREAMING


def test_a_namespace_without_its_admin_secret_is_refused(
    stubbed: tuple["CloudFormationClient", Stubber],
) -> None:
    client, stubber = stubbed
    for name, outputs in (("HirestreamLake", LAKE), ("HirestreamWarehouse", WAREHOUSE)):
        stubber.add_response("describe_stacks", stack(name, outputs), {"StackName": name})
    with pytest.raises(CloudError, match="the namespace hirestream has no admin secret"):
        aws.resolve_warehouse(client, serverless({"namespaceName": "hirestream"}))


def test_a_namespace_it_cannot_read_is_named(
    stubbed: tuple["CloudFormationClient", Stubber],
) -> None:
    client, stubber = stubbed
    for name, outputs in (("HirestreamLake", LAKE), ("HirestreamWarehouse", WAREHOUSE)):
        stubber.add_response("describe_stacks", stack(name, outputs), {"StackName": name})
    refusing = boto3.client("redshift-serverless", region_name="us-east-1")
    stub = Stubber(refusing)
    stub.add_client_error("get_namespace", "AccessDeniedException", "not allowed")
    stub.activate()
    with pytest.raises(CloudError, match=r"cannot read the namespace hirestream: .*not allowed"):
        aws.resolve_warehouse(client, refusing)


def test_a_stack_not_deployed_is_named(stubbed: tuple["CloudFormationClient", Stubber]) -> None:
    client, stubber = stubbed
    stubber.add_client_error(
        "describe_stacks", "ValidationError", "Stack with id HirestreamLake does not exist"
    )
    with pytest.raises(CloudError, match="HirestreamLake is not deployed: `make cloud-deploy"):
        aws.resolve(client)


@pytest.mark.parametrize(
    ("outputs", "status", "message"),
    [
        (LAKE, "ROLLBACK_COMPLETE", "HirestreamLake is ROLLBACK_COMPLETE, not deployed"),
        (LAKE, "CREATE_IN_PROGRESS", "HirestreamLake is CREATE_IN_PROGRESS, not deployed"),
        ({"LakeBucketName": "b"}, "CREATE_COMPLETE", "has no output ArtifactsBucketName"),
    ],
)
def test_a_stack_that_isnt_usable_is_refused(
    stubbed: tuple["CloudFormationClient", Stubber],
    outputs: dict[str, str],
    status: str,
    message: str,
) -> None:
    client, stubber = stubbed
    stubber.add_response("describe_stacks", stack("HirestreamLake", outputs, status))
    with pytest.raises(CloudError, match=message):
        aws.resolve(client)


def test_a_session_needs_a_profile(fake_aws: None) -> None:
    with pytest.raises(CloudError, match="AWS_PROFILE is not set: sign in with `aws login"):
        aws.session({})
    with pytest.raises(CloudError, match="profile nowhere: The config profile"):
        aws.session({"AWS_PROFILE": "nowhere"})  # the config file points nowhere in tests


def test_a_session_signs_in_before_any_call(
    fake_aws: None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    config = tmp_path / "aws-config"
    config.write_text("[profile empty]\nregion = us-east-1\n")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(config))
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    with pytest.raises(CloudError, match="profile empty has no credentials: sign in with"):
        aws.session({"AWS_PROFILE": "empty"})  # the profile wins over the environment's keys

    def missing(self: boto3.Session) -> None:
        raise MissingDependencyException(msg='pip install "botocore[crt]"')

    monkeypatch.setattr(boto3.Session, "get_credentials", missing)
    with pytest.raises(CloudError, match=r"profile empty: .*botocore\[crt\]"):
        aws.session({"AWS_PROFILE": "empty"})


def test_the_deployment_names_its_role() -> None:
    found = Deployment("l", "a", "app", "arn:aws:iam::000000000000:role/path/name")
    assert found.job_role_name == "name"
    assert found.region == "us-east-1"
