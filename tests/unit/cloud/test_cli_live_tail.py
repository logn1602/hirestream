"""`hirestream cloud live-tail` (ADR-0065) on a tiny lake with two days held back, moto's Kinesis
and S3, and a CloudWatch that says Firehose has delivered whatever Kinesis holds."""

import gzip
import shutil
from datetime import UTC, date, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any

import boto3
import pytest

from hirestream.chain_runs import ChainRun
from hirestream.cli import app
from hirestream.cloud import aws, chain, streams, upload
from hirestream.cloud.register import S3Register
from hirestream.generator.config import load_config
from hirestream.generator.manifest import read_manifest
from hirestream.generator.run import hold_back_backfill
from tests.cli import cli_runner, plain
from tests.unit.cloud.conftest import DEPLOYMENT
from tests.unit.cloud.test_streams import STREAMING, Clock, held

runner = cli_runner()
BUCKET = DEPLOYMENT.lake_bucket
D1, D2 = date(2025, 3, 30), date(2025, 3, 31)  # tiny's last two days


class Session:
    """boto3's session but for CloudWatch, which reports what `share` of the records sent makes."""

    share = 1.0

    def client(self, name: str) -> Any:
        return self if name == "cloudwatch" else boto3.client(name, region_name="us-east-1")  # type: ignore[call-overload]

    def get_metric_statistics(self, **query: Any) -> dict[str, Any]:
        source = query["Dimensions"][0]["Value"].removesuffix("-to-bronze")
        sent = held(self.client("kinesis"), STREAMING.streams[source])
        return {"Datapoints": [{"Sum": sent * self.share}]}


@pytest.fixture(scope="module")
def backfilled(base_config_path: Path, tmp_path_factory: pytest.TempPathFactory) -> Path:
    lake = tmp_path_factory.mktemp("held") / "lake"
    hold_back_backfill(load_config(base_config_path, "tiny"), lake, 2, run_id="g1")
    return lake


@pytest.fixture
def lake(backfilled: Path, fake_aws: None, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A copy of the held-back lake, the streams, and a bucket its first bulk run has filled."""
    root = tmp_path / "lake"
    shutil.copytree(backfilled, root)
    monkeypatch.setenv("HIRESTREAM_LAKE_ROOT", str(root))
    kinesis = boto3.client("kinesis", region_name="us-east-1")
    for name in STREAMING.streams.values():
        kinesis.create_stream(StreamName=name, ShardCount=1)
    monkeypatch.setattr(aws, "session", Session)
    monkeypatch.setattr(aws, "resolve_streaming", lambda client: STREAMING)
    clock = Clock()  # nothing here waits for real
    quick = partial(streams.KinesisTransport, sleep=clock.sleep, clock=clock.monotonic)
    monkeypatch.setattr(streams, "KinesisTransport", quick)
    s3 = boto3.client("s3", region_name="us-east-1")
    upload.upload(s3, BUCKET, upload.plan(s3, BUCKET, root), replace=False, echo=print)
    first = ChainRun("bulk", D1 - timedelta(days=1), "bulk", datetime(2026, 12, 27, tzinfo=UTC))
    S3Register(s3, BUCKET, "g1").add("g1", first)
    return root


def tail(*args: str) -> tuple[int, str]:
    result = runner.invoke(app, ["cloud", "live-tail", *args])
    return result.exit_code, plain(result.output)


def parts(lake: Path) -> dict[str, int]:
    """Every stream part in the lake and its lines."""
    found = [p for s in ("scheduling", "jobboard") for p in (lake / "bronze" / s).rglob("*.gz")]
    return {p.relative_to(lake).as_posix(): len(gzip.open(p).readlines()) for p in found}


def test_a_day_goes_through_kinesis_and_the_chain_reads_it_by_arrival(lake: Path) -> None:
    s3 = boto3.client("s3", region_name="us-east-1")
    before = parts(lake)
    start = datetime.now(UTC).replace(microsecond=0)
    code, out = tail("--date", "2025-03-30")
    assert code == 0, out
    assert "2025-03-30 of generator run g1" in out and "next: hirestream cloud pipeline" in out

    # Every line of the day is in Kinesis and in the lake's own files, the reference copy.
    new = {key: n for key, n in parts(lake).items() if key not in before}
    kinesis = boto3.client("kinesis", region_name="us-east-1")
    sent = {s: held(kinesis, name) for s, name in STREAMING.streams.items()}
    assert sent == {s: sum(n for k, n in new.items() if f"/{s}/" in k) for s in sent}
    assert min(sent.values()) > 0

    # The run remembers when the day had arrived, and its chain lists the hours before that.
    run = read_manifest(lake / "_runs" / "g1" / "manifest.json")
    assert run.landed_through == D1 and list(run.arrived_by) == [D1]
    arrived = chain.arrived_by(lake, "g1", D1)
    assert arrived is not None and start <= arrived <= datetime.now(UTC)
    assert chain.arrived_by(lake, "g1", D1 - timedelta(days=1)) is None  # it was uploaded

    # The upload takes the day's HRIS file and the manifest, not the parts Firehose delivered.
    assert upload.staying(lake) == set(new)
    found = upload.plan(s3, BUCKET, lake)
    assert [k for k, _ in found.updated] == ["_runs/g1/manifest.json"] and not found.different
    assert [k.split("/")[1:3] for k, _ in found.new] == [["hris", "snapshot_date=2025-03-31"]]

    # The last day: the lag tail's later arrival days are its own, and stay here too.
    code, out = tail()
    assert code == 0 and "2025-03-31 of generator run g1" in out and "complete: ground_truth" in out
    assert upload.staying(lake) == set(parts(lake)) - set(before)
    assert any("mm=04" in key for key in upload.staying(lake))
    assert "has landed its whole window, nothing to do" in tail()[1]


def test_a_day_firehose_doesnt_deliver_isnt_landed(
    lake: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    before = parts(lake)
    monkeypatch.setattr(Session, "share", 0.5)
    code, out = tail()
    assert code == 1 and "in 20 minutes. The day isn't recorded as landed" in out
    run = read_manifest(lake / "_runs" / "g1" / "manifest.json")
    assert run.landed_through == D1 - timedelta(days=1) and run.arrived_by == {}
    assert not (lake / "_runs" / "g1" / "live-tail.lock").exists()
    # Its parts are in the lake but no manifest lists them, so an upload leaves them.
    assert upload.staying(lake) == set(parts(lake)) - set(before) != set()


def test_it_refuses_what_it_cant_land(lake: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    code, out = tail("--date", "2025-03-31")
    assert code == 2 and "the next day to land is 2025-03-30" in out
    code, out = tail("--date", "30/03/2025")
    assert code == 2 and "not a YYYY-MM-DD date" in out
    code, out = tail("--date", "2025-03-29")
    assert code == 0 and "2025-03-29 has landed already" in out

    s3 = boto3.client("s3", region_name="us-east-1")
    s3.delete_object(Bucket=BUCKET, Key="state/chain_runs/g1/bulk.json")
    code, out = tail()
    assert code == 1 and "has no run of g1 yet" in out
    s3.put_object(Bucket=BUCKET, Key="_runs/other/manifest.json", Body=b"{}")
    code, out = tail()
    assert code == 1 and "holds generator run other" in out
    monkeypatch.setenv("HIRESTREAM_LAKE_ROOT", str(lake / "empty"))
    code, out = tail()
    assert code == 1 and "holds none" in out
    kinesis = boto3.client("kinesis", region_name="us-east-1")
    assert held(kinesis, "jobboard-events") == 0  # nothing was sent
