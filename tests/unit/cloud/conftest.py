"""moto's AWS for the cloud commands' tests. Nothing here can reach AWS or read a real profile:
moto intercepts every call, the credentials are fake, and the config files point nowhere."""

from collections.abc import Iterator
from pathlib import Path

import boto3
import pytest
from moto import mock_aws

from hirestream.cloud.aws import Deployment

DEPLOYMENT = Deployment(
    lake_bucket="hirestream-lake-test",
    artifacts_bucket="hirestream-artifacts-test",
    application_id="00app",
    job_role_arn="arn:aws:iam::000000000000:role/hirestream-pipeline-emr",
)


@pytest.fixture
def fake_aws(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[None]:
    for key in ("AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_SESSION_TOKEN"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "no-aws-config"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "no-aws-credentials"))
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        for bucket in (DEPLOYMENT.lake_bucket, DEPLOYMENT.artifacts_bucket):
            s3.create_bucket(Bucket=bucket)
        yield
