"""Copying a local lake's landed files to the lake bucket (ADR-0060), against moto's S3."""

from pathlib import Path

import boto3
import pytest

from hirestream.cloud import upload
from hirestream.cloud.aws import CloudError
from tests.unit.cloud.conftest import DEPLOYMENT

BUCKET = DEPLOYMENT.lake_bucket
FILES = {
    "bronze/scheduling/dt=2025-03-01/hour=10/a.jsonl.gz": b"lines",
    "bronze/hris/snapshot_date=2025-03-01/employees_20250301_r1.csv.gz": b"rows",
    "bronze/ats/candidates/part-0.parquet": b"parquet",
    "bronze/ats/candidates/.part-0.parquet.crc": b"hadoop's checksum",  # hidden: stays
    "_runs/r1/manifest.json": b"{}",
    "state/ats_watermarks/20250302T000000Z.json": b"{}",
    "state/current/scheduling.json": b"{}",  # the cloud lake's own: never copied
    "silver/scheduling_events/x.parquet": b"silver",  # built on EMR, not copied
}


@pytest.fixture
def local_lake(tmp_path: Path) -> Path:
    for key, data in FILES.items():
        (tmp_path / key).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / key).write_bytes(data)
    return tmp_path


def sent_keys(s3: object) -> list[str]:
    keys: list[str] = []
    s3.meta.events.register(  # type: ignore[attr-defined]
        "before-parameter-build.s3.PutObject", lambda params, **_: keys.append(params["Key"])
    )
    return keys


def test_landed_files_go_up_once_with_the_commit_records_last(
    fake_aws: None, local_lake: Path
) -> None:
    s3 = boto3.client("s3", region_name="us-east-1")
    keys = sent_keys(s3)
    found = upload.plan(s3, BUCKET, local_lake)
    assert (len(found.new), len(found.different), found.same) == (5, 0, 0)
    assert found.bytes_to_send == len(b"lines" + b"rows" + b"parquet" + b"{}" + b"{}")
    lines: list[str] = []
    assert upload.upload(s3, BUCKET, found, replace=False, echo=lines.append) == 5
    assert keys[-1] == "state/ats_watermarks/20250302T000000Z.json"
    assert {k.split("/")[0] for k in keys[:-1]} == {"bronze", "_runs"}
    assert lines == ["bronze/: done", "_runs/: done", "state/ats_watermarks/: done"]
    again = upload.plan(s3, BUCKET, local_lake)
    assert (again.new, again.different, again.same) == ([], [], 5)


def test_an_object_that_differs_is_refused_unless_replaced(
    fake_aws: None, local_lake: Path
) -> None:
    s3 = boto3.client("s3", region_name="us-east-1")
    upload.upload(s3, BUCKET, upload.plan(s3, BUCKET, local_lake), replace=False, echo=print)
    changed = "bronze/hris/snapshot_date=2025-03-01/employees_20250301_r1.csv.gz"
    (local_lake / changed).write_bytes(b"other rows")
    keys = sent_keys(s3)
    found = upload.plan(s3, BUCKET, local_lake)
    assert [k for k, _ in found.different] == [changed]
    with pytest.raises(CloudError, match=f"1 object in s3://{BUCKET} differ .*{changed}"):
        upload.upload(s3, BUCKET, found, replace=False, echo=print)
    assert keys == []  # nothing sent
    assert upload.upload(s3, BUCKET, found, replace=True, echo=print) == 1
    assert s3.get_object(Bucket=BUCKET, Key=changed)["Body"].read() == b"other rows"


def test_no_lake_no_plan(fake_aws: None, tmp_path: Path) -> None:
    s3 = boto3.client("s3", region_name="us-east-1")
    with pytest.raises(CloudError, match="no lake at"):
        upload.plan(s3, BUCKET, tmp_path / "missing")
    with pytest.raises(CloudError, match="cannot list s3://nobody-bucket/bronze/"):
        upload.plan(s3, "nobody-bucket", tmp_path)


def test_a_failed_put_stops_the_upload(fake_aws: None, local_lake: Path) -> None:
    s3 = boto3.client("s3", region_name="us-east-1")
    found = upload.plan(s3, BUCKET, local_lake)
    lines: list[str] = []
    with pytest.raises(CloudError, match=r"cannot upload bronze/.*NoSuchBucket.*; sent 0 before"):
        upload.upload(s3, "nobody-bucket", found, replace=False, echo=lines.append)
    assert lines == []  # bronze never finished, so the commit records were never sent
