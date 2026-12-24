"""The live tail's way into the lake bucket: Kinesis, then Firehose (SPEC §2.1, §16, ADR-0065).

`KinesisTransport` is the live tail's `Transport`. It sends a landed day's stream lines to the
Kinesis streams, and `settle` waits until Firehose has put them all in bronze, so the day's chain
can start. Firehose holds records for up to five minutes before it writes them (its buffer), so a
day takes a few minutes to arrive however small it is.

How it knows: Firehose reports the records it delivered to S3 each minute as a CloudWatch metric.
Bronze itself can't be asked. The bucket refuses bronze reads to anyone but the pipeline's roles,
and a listing shows objects, not how many records they hold.

- **Counted from the first record sent**, to the minute, and only one day is ever under way.
- **At least once:** a record delivered twice counts twice, so the count can be reached while
  another record is still on its way. It would land in a later run's listing window, and the next
  run takes it.
- **A Firehose stream starts reading at the newest record when it is created,** so lines sent
  before it is attached are never delivered. The wait then times out, and the day, not recorded,
  is sent again by the next try.
"""

from __future__ import annotations

import time
from collections import Counter
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, Final

from botocore.exceptions import BotoCoreError, ClientError

from hirestream.cloud.aws import CloudError, StreamingDeployment
from hirestream.generator.chaos import Delivery
from hirestream.generator.sinks import SHARD_RECORDS_PER_S, SOURCE_DIRS, KinesisSink

DELIVERED: Final = "DeliveryToS3.Records"
POLL_SECONDS: Final = 30.0  # the metric has a point a minute
TIMEOUT_SECONDS: Final = 20 * 60.0  # the buffer's five minutes and the metric's delay, with room
RECORDS_PER_S: Final = 0.8 * SHARD_RECORDS_PER_S  # each stream has one shard (SPEC §16)


class KinesisTransport:
    """Sends lines to the deployment's streams and waits for its Firehoses to deliver them.
    `kinesis` and `cloudwatch` are boto3 clients."""

    def __init__(
        self,
        kinesis: Any,
        cloudwatch: Any,
        deployment: StreamingDeployment,
        *,
        batch_max: int,
        max_retries: int,
        echo: Callable[[str], None],
        timeout_s: float = TIMEOUT_SECONDS,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._sink = KinesisSink(
            kinesis,
            {service: deployment.streams[folder] for service, folder in SOURCE_DIRS.items()},
            batch_max=batch_max,
            max_retries=max_retries,
            records_per_s=RECORDS_PER_S,
            sleep=sleep,
        )
        self._cloudwatch = cloudwatch
        self._firehoses = deployment.firehoses
        self._echo = echo
        self._timeout_s = timeout_s
        self._now, self._sleep, self._clock = now, sleep, clock
        self._sent: Counter[str] = Counter()  # bronze source -> records since the last settle
        self._since: datetime | None = None  # when the first of them was sent

    def write(self, deliveries: Sequence[Delivery]) -> None:
        if self._since is None:
            self._since = self._now()
        try:
            self._sink.write(deliveries)
        except (ClientError, BotoCoreError) as exc:  # the call, not some of its records
            raise CloudError(f"cannot send to Kinesis: {exc}") from exc
        self._sent.update(SOURCE_DIRS[d.source] for d in deliveries)

    def close(self) -> None:
        self._sink.close()

    def settle(self) -> datetime:
        """Wait until Firehose has delivered every record sent since the last call; the time by
        which it had. A CloudError when it hasn't within the timeout."""
        if self._since is None:
            return self._now()
        since, sent = self._since, dict(self._sent)
        shown = ", ".join(f"{source} {n:,}" for source, n in sorted(sent.items()))
        self._echo(f"sent to Kinesis: {shown}; waiting for Firehose to deliver them")
        deadline = self._clock() + self._timeout_s
        while True:
            delivered = {source: self._delivered(source, since) for source in sent}
            if all(delivered[source] >= n for source, n in sent.items()):
                self._sent.clear()
                self._since = None
                return self._now().replace(microsecond=0)
            if self._clock() >= deadline:
                counts = ", ".join(
                    f"{source} {delivered[source]:,} of {n:,}" for source, n in sorted(sent.items())
                )
                raise CloudError(
                    f"Firehose delivered {counts} in {self._timeout_s / 60:.0f} minutes. The day "
                    "isn't recorded as landed: run it again to send it again (silver keeps one "
                    "of each event). If nothing arrives, look in bronze/_firehose_errors/ and in "
                    "the Firehose's log group"
                )
            self._sleep(POLL_SECONDS)

    def _delivered(self, source: str, since: datetime) -> int:
        """The records the source's Firehose has put into S3 since the minute of `since`."""
        try:
            found = self._cloudwatch.get_metric_statistics(
                Namespace="AWS/Firehose",
                MetricName=DELIVERED,
                Dimensions=[{"Name": "DeliveryStreamName", "Value": self._firehoses[source]}],
                StartTime=since.replace(second=0, microsecond=0),
                EndTime=self._now() + timedelta(minutes=1),
                Period=60,
                Statistics=["Sum"],
            )
        except (ClientError, BotoCoreError) as exc:
            raise CloudError(f"cannot read {source}'s Firehose metrics: {exc}") from exc
        return int(sum(point["Sum"] for point in found["Datapoints"]))
