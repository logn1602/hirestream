"""Copying a local lake's landed files to the lake bucket (ADR-0060), against moto's S3."""

from datetime import UTC, date, datetime
from pathlib import Path

import boto3
import pytest

from hirestream.cloud import upload
from hirestream.cloud.aws import CloudError
from tests.unit.cloud.conftest import DEPLOYMENT
from tests.unit.cloud.runs import write_run

BUCKET = DEPLOYMENT.lake_bucket
FILES = {
    "bronze/scheduling/yyyy=2025/mm=03/dd=01/hh=10/a.jsonl.gz": b"lines",
    "bronze/hris/snapshot_date=2025-03-01/employees_20250301_r1.csv.gz": b"rows",
    "bronze/ats/candidates/part-0.parquet": b"parquet",
    "bronze/ats/candidates/.part-0.parquet.crc": b"hadoop's checksum",  # hidden: stays
    "state/ats_watermarks/20250302T000000Z.json": b"{}",
    "state/current/scheduling.json": b"{}",  # the cloud lake's own: never copied
    "silver/scheduling_events/x.parquet": b"silver",  # built on EMR, not copied
}


@pytest.fixture
def local_lake(tmp_path: Path) -> Path:
    for key, data in FILES.items():
        (tmp_path / key).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / key).write_bytes(data)
    write_run(tmp_path, "r1", files=[key for key in FILES if "/hh=" in key])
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
    manifest = (local_lake / "_runs" / "r1" / "manifest.json").stat().st_size
    assert found.bytes_to_send == len(b"lines" + b"rows" + b"parquet" + b"{}") + manifest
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


def test_a_run_record_that_moved_on_replaces_the_buckets(fake_aws: None, local_lake: Path) -> None:
    s3 = boto3.client("s3", region_name="us-east-1")
    upload.upload(s3, BUCKET, upload.plan(s3, BUCKET, local_lake), replace=False, echo=print)
    listed = [key for key in FILES if "/hh=" in key]
    write_run(local_lake, "r1", files=listed, landed_through=date(2025, 12, 29))
    found = upload.plan(s3, BUCKET, local_lake)
    key = "_runs/r1/manifest.json"
    assert ([k for k, _ in found.updated], found.new, found.different) == ([key], [], [])
    assert found.bytes_to_send == (local_lake / key).stat().st_size
    assert upload.upload(s3, BUCKET, found, replace=False, echo=print) == 1
    assert b"2025-12-29" in s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()


def test_stream_parts_that_didnt_land_by_upload_stay_here(fake_aws: None, local_lake: Path) -> None:
    root = "bronze/jobboard/yyyy=2025/mm=12"
    uploaded, through_kinesis = f"{root}/dd=30/hh=23/a.jsonl.gz", f"{root}/dd=31/hh=00/b.jsonl.gz"
    late = "bronze/jobboard/yyyy=2026/mm=01/dd=04/hh=07/c.jsonl.gz"  # the last day's lag tail
    unrecorded = f"{root}/dd=30/hh=23/d.jsonl.gz"  # a tail that stopped before its record
    for key in (uploaded, through_kinesis, late, unrecorded):
        (local_lake / key).parent.mkdir(parents=True, exist_ok=True)
        (local_lake / key).write_bytes(b"lines")
    last = date(2025, 12, 31)
    listed = [uploaded, through_kinesis, late, *(k for k in FILES if "/hh=" in k)]
    arrived = {last: datetime(2026, 12, 27, 16, tzinfo=UTC)}
    write_run(local_lake, "r1", files=listed, landed_through=last, arrived_by=arrived)
    assert upload.staying(local_lake) == {through_kinesis, late, unrecorded}
    s3 = boto3.client("s3", region_name="us-east-1")
    sent = {key for key, _ in upload.plan(s3, BUCKET, local_lake).new}
    assert uploaded in sent and sent.isdisjoint({through_kinesis, late, unrecorded})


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
