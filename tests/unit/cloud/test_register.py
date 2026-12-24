"""The run register of the lake in S3 (ADR-0064), against moto's S3, which refuses a second
`If-None-Match: *` as S3 does. The rules themselves are tested in tests/unit/test_chain_runs.py."""

import json
from datetime import UTC, date, datetime, timedelta
from typing import Any

import boto3
import pytest

from hirestream import chain_runs
from hirestream.chain_runs import Admission, ChainRun, RefusedError, RegisterError
from hirestream.cloud.register import S3Register
from tests.unit.cloud.conftest import DEPLOYMENT

BUCKET = DEPLOYMENT.lake_bucket
D1, D2 = date(2025, 12, 28), date(2025, 12, 29)
T0 = datetime(2026, 12, 25, 15, 0, tzinfo=UTC)


@pytest.fixture
def s3(fake_aws: None) -> Any:
    return boto3.client("s3", region_name="us-east-1")


def admit(s3: Any, run_id: str, day: date, minute: int = 0) -> Admission:
    when = T0 + timedelta(minutes=minute)
    return chain_runs.admit(S3Register(s3, BUCKET, "g1"), run_id, day, "bulk", now=when)


def keys(s3: Any) -> list[str]:
    return [o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET).get("Contents", [])]


def test_the_first_run_registers_before_anything_is_uploaded(s3: Any) -> None:
    admitted = admit(s3, "r1", D1)
    assert admitted.registered and admitted.generator_run == "g1" and admitted.runs == 1
    assert keys(s3) == ["state/chain_runs/g1/r1.json"]
    body = s3.get_object(Bucket=BUCKET, Key="state/chain_runs/g1/r1.json")["Body"].read()
    assert json.loads(body) == {
        "run_id": "r1",
        "day": "2025-12-28",
        "mode": "bulk",
        "registered_at": "2026-12-25T15:00:00+00:00",
    }
    again = admit(s3, "r1", D1, minute=1)  # the rest of a run that stopped
    assert not again.registered and again.run == admitted.run


def test_the_rules_hold_on_s3(s3: Any) -> None:
    s3.put_object(Bucket=BUCKET, Key="_runs/g1/manifest.json", Body=b"{}")
    admit(s3, "r1", D1)
    admit(s3, "r2", D2, minute=1)
    before = keys(s3)
    with pytest.raises(RefusedError, match=r"run r1 \(2025-12-28\) isn't the latest run: r2"):
        admit(s3, "r1", D1, minute=2)
    with pytest.raises(RefusedError, match="2025-12-28 is before 2025-12-29, which r2 ran"):
        admit(s3, "r3", D1, minute=2)
    assert keys(s3) == before


def test_s3_keeps_the_first_record_of_a_run(s3: Any) -> None:
    register = S3Register(s3, BUCKET, "g1")
    first = ChainRun("r1", D1, "bulk", T0)
    register.add("g1", first)
    register.add("g1", ChainRun("r1", D2, "bulk", T0 + timedelta(seconds=1)))
    assert register.runs("g1") == [first]


def test_a_register_longer_than_a_listing_page_is_read_whole(s3: Any) -> None:
    register = S3Register(s3, BUCKET, "g1")
    s3.meta.events.register(
        "before-parameter-build.s3.ListObjectsV2",
        lambda params, **_: params.update(MaxKeys=2),
    )
    for n in range(5):
        register.add("g1", ChainRun(f"r{n}", D1, "bulk", T0 + timedelta(minutes=5 - n)))
    assert [r.run_id for r in register.runs("g1")] == ["r4", "r3", "r2", "r1", "r0"]


def test_a_bucket_that_holds_another_lake_is_refused(s3: Any) -> None:
    s3.put_object(Bucket=BUCKET, Key="_runs/tiny/manifest.json", Body=b"{}")
    with pytest.raises(RegisterError, match="holds generator run tiny, and the local lake g1"):
        admit(s3, "r1", D1)
    assert keys(s3) == ["_runs/tiny/manifest.json"]


def test_a_call_s3_refuses_says_which(s3: Any) -> None:
    register = S3Register(s3, "no-such-bucket", "g1")
    record = ChainRun("r1", D1, "bulk", T0)
    with pytest.raises(RegisterError, match="cannot list s3://no-such-bucket/_runs/"):
        register.generator_run()
    with pytest.raises(RegisterError, match="cannot write s3://no-such-bucket/state/chain_runs"):
        register.add("g1", record)
    with pytest.raises(RegisterError, match="cannot read s3://hirestream-lake-test/nothing"):
        S3Register(s3, BUCKET, "g1")._read("nothing")
