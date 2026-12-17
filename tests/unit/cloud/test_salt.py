"""The PII salt in SSM Parameter Store (ADR-0060), against moto's SSM."""

import boto3
import pytest
from botocore.stub import Stubber

from hirestream.cloud import salt
from hirestream.cloud.aws import CloudError
from hirestream.transforms.common.pii import PiiKey
from tests.pii import TEST_KEY, TEST_SALT

OTHER = PiiKey("another-test-salt-0123456789abcdefgh")


def test_the_salt_goes_in_once_as_a_secure_string(fake_aws: None) -> None:
    ssm = boto3.client("ssm", region_name="us-east-1")
    assert salt.put_salt(ssm, TEST_KEY, replace=False) == "created"
    stored = ssm.get_parameter(Name=salt.PARAMETER, WithDecryption=True)["Parameter"]
    assert (stored["Type"], stored["Value"]) == ("SecureString", TEST_SALT)
    raw = ssm.get_parameter(Name=salt.PARAMETER)["Parameter"]["Value"]
    assert raw != TEST_SALT  # encrypted at rest; only a decrypting read gives it back
    tags = ssm.list_tags_for_resource(ResourceType="Parameter", ResourceId=salt.PARAMETER)
    assert {t["Key"]: t["Value"] for t in tags["TagList"]}["project"] == "hirestream"
    assert salt.put_salt(ssm, TEST_KEY, replace=False) == "unchanged"


def test_another_salt_is_refused_unless_replaced(fake_aws: None) -> None:
    ssm = boto3.client("ssm", region_name="us-east-1")
    salt.put_salt(ssm, TEST_KEY, replace=False)
    with pytest.raises(CloudError, match="holds another salt") as caught:
        salt.put_salt(ssm, OTHER, replace=False)
    message = str(caught.value)
    assert TEST_KEY.fingerprint in message and OTHER.fingerprint in message
    assert TEST_SALT not in message and OTHER.salt not in message
    assert salt.put_salt(ssm, OTHER, replace=True) == "replaced"
    stored = ssm.get_parameter(Name=salt.PARAMETER, WithDecryption=True)["Parameter"]["Value"]
    assert stored == OTHER.salt


def test_an_unusable_stored_salt_is_reported_without_its_value(fake_aws: None) -> None:
    ssm = boto3.client("ssm", region_name="us-east-1")
    ssm.put_parameter(Name=salt.PARAMETER, Value="tiny-salt", Type="SecureString")
    with pytest.raises(CloudError, match="holds an unusable salt: the PII salt is 9") as caught:
        salt.put_salt(ssm, TEST_KEY, replace=True)
    assert "tiny-salt" not in str(caught.value)


def test_an_error_is_named_by_its_code_alone(fake_aws: None) -> None:
    """SSM's validation messages can quote what was sent: the salt."""
    ssm = boto3.client("ssm", region_name="us-east-1")
    with Stubber(ssm) as stubber:
        stubber.add_client_error("get_parameter", "ParameterNotFound", "no parameter")
        stubber.add_client_error("put_parameter", "ValidationException", f"value {TEST_SALT} bad")
        with pytest.raises(CloudError) as caught:
            salt.put_salt(ssm, TEST_KEY, replace=False)
    assert str(caught.value) == f"cannot write {salt.PARAMETER}: ValidationException"
