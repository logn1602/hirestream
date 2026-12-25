"""The live tail's transport (ADR-0065): lines into Kinesis (moto's), then the wait until
Firehose, which moto doesn't run, reports them delivered (a scripted CloudWatch)."""

from collections.abc import Iterator, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import boto3
import pytest
from botocore.exceptions import ClientError

from hirestream.cloud.aws import CloudError, StreamingDeployment
from hirestream.cloud.streams import POLL_SECONDS, KinesisTransport
from hirestream.generator.chaos import Delivery
from tests.unit.cloud.conftest import DEPLOYMENT

STREAMING = StreamingDeployment(
    lake_bucket=DEPLOYMENT.lake_bucket,
    streams={"scheduling": "interview-events", "jobboard": "jobboard-events"},
    firehoses={"scheduling": "scheduling-to-bronze", "jobboard": "jobboard-to-bronze"},
)
SENT_AT = datetime(2026, 12, 27, 15, 30, 42, 7, tzinfo=UTC)


class Clock:
    """Time that moves only when something sleeps."""

    def __init__(self) -> None:
        self.passed = 0.0

    def sleep(self, seconds: float) -> None:
        self.passed += seconds

    def monotonic(self) -> float:
        return self.passed

    def now(self) -> datetime:
        return SENT_AT + timedelta(seconds=self.passed)


class Metrics:
    """CloudWatch, where each poll of a Firehose finds the next of its scripted datapoints."""

    def __init__(self, **delivered: Sequence[list[float]]) -> None:
        self.delivered = {f"{source}-to-bronze": list(d) for source, d in delivered.items()}
        self.asked: list[dict[str, Any]] = []

    def get_metric_statistics(self, **query: Any) -> dict[str, Any]:
        self.asked.append(query)
        points = self.delivered[query["Dimensions"][0]["Value"]]
        found = points.pop(0) if len(points) > 1 else points[0]
        return {"Datapoints": [{"Sum": value} for value in found]}


@pytest.fixture
def kinesis(fake_aws: None) -> Iterator[Any]:
    client = boto3.client("kinesis", region_name="us-east-1")
    for name in STREAMING.streams.values():
        client.create_stream(StreamName=name, ShardCount=1)
    yield client


def transport(kinesis: Any, metrics: Any, clock: Clock, echoed: list[str]) -> KinesisTransport:
    return KinesisTransport(
        kinesis, metrics, STREAMING, batch_max=500, max_retries=5, echo=echoed.append,
        timeout_s=600, now=clock.now, sleep=clock.sleep, clock=clock.monotonic,
    )  # fmt: skip


def lines(source: str, n: int) -> list[Delivery]:
    return [Delivery(i, source, f"k{i}", b"{}") for i in range(n)]


def held(kinesis: Any, stream: str) -> int:
    shard = kinesis.list_shards(StreamName=stream)["Shards"][0]["ShardId"]
    start = kinesis.get_shard_iterator(
        StreamName=stream, ShardId=shard, ShardIteratorType="TRIM_HORIZON"
    )["ShardIterator"]
    return len(kinesis.get_records(ShardIterator=start, Limit=10_000)["Records"])


def test_it_waits_until_every_source_is_delivered(kinesis: Any) -> None:
    clock, echoed = Clock(), list[str]()
    # The scheduling lines land in one object; the job board's in two, a minute apart.
    metrics = Metrics(scheduling=[[], [40.0]], jobboard=[[], [500.0], [500.0, 700.0]])
    sender = transport(kinesis, metrics, clock, echoed)
    sender.write([*lines("scheduling-service", 40), *lines("jobboard-web", 1_200)])
    sender.close()
    assert (held(kinesis, "interview-events"), held(kinesis, "jobboard-events")) == (40, 1_200)
    sending = clock.passed
    assert sending == pytest.approx(1_240 / 800)  # paced below what a shard takes

    arrived = sender.settle()
    assert clock.passed == pytest.approx(sending + 2 * POLL_SECONDS)
    assert arrived == clock.now().replace(microsecond=0)
    assert echoed == [
        "sent to Kinesis: jobboard 1,200, scheduling 40; waiting for Firehose to deliver them"
    ]
    query = metrics.asked[0]
    assert (query["Namespace"], query["MetricName"]) == ("AWS/Firehose", "DeliveryToS3.Records")
    assert query["StartTime"] == datetime(2026, 12, 27, 15, 30, tzinfo=UTC)  # the whole minute
    assert (query["Period"], query["Statistics"]) == (60, ["Sum"])


def test_each_day_is_counted_from_its_own_first_line(kinesis: Any) -> None:
    clock, metrics = Clock(), Metrics(jobboard=[[3.0], [2.0]])
    sender = transport(kinesis, metrics, clock, [])
    sender.write(lines("jobboard-web", 3))
    sender.settle()
    clock.sleep(3600)
    sender.write(lines("jobboard-web", 2))
    sender.settle()  # two are enough now: the first day's three aren't waited for again
    assert metrics.asked[1]["StartTime"] == datetime(2026, 12, 27, 16, 30, tzinfo=UTC)


def test_a_day_without_lines_has_nothing_to_wait_for(kinesis: Any) -> None:
    clock, metrics = Clock(), Metrics()
    assert transport(kinesis, metrics, clock, []).settle() == SENT_AT
    assert metrics.asked == []


def test_a_day_firehose_doesnt_deliver_times_out(kinesis: Any) -> None:
    clock, metrics = Clock(), Metrics(scheduling=[[2.0]], jobboard=[[]])
    sender = transport(kinesis, metrics, clock, [])
    sender.write([*lines("scheduling-service", 2), *lines("jobboard-web", 5)])
    with pytest.raises(CloudError, match="jobboard 0 of 5, scheduling 2 of 2 in 10 minutes"):
        sender.settle()
    assert 600 <= clock.passed < 600 + 2 * POLL_SECONDS


def test_a_call_aws_refuses_says_which(kinesis: Any) -> None:
    denied = ClientError({"Error": {"Code": "AccessDenied", "Message": "no"}}, "Call")

    class Refuses:
        def put_records(self, **_: Any) -> Any:
            raise denied

        def get_metric_statistics(self, **_: Any) -> Any:
            raise denied

    clock = Clock()
    with pytest.raises(CloudError, match=r"cannot send to Kinesis: .*AccessDenied"):
        transport(Refuses(), Metrics(), clock, []).write(lines("jobboard-web", 1))
    sender = transport(kinesis, Refuses(), clock, [])
    sender.write(lines("jobboard-web", 1))
    with pytest.raises(CloudError, match="cannot read jobboard's Firehose metrics"):
        sender.settle()
