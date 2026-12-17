"""HirestreamStreaming: a Kinesis stream and a Firehose into bronze per event source (SPEC §16).

Deployed only for T4.6's live-tail session, so idle shards never sit billing.
"""

from typing import Any

import aws_cdk as cdk
from aws_cdk import aws_kinesis as kinesis
from aws_cdk import aws_kinesisfirehose as firehose
from aws_cdk import aws_s3 as s3
from constructs import Construct

from infra.config import STREAMS

HOUR_PREFIX = "yyyy=!{timestamp:yyyy}/mm=!{timestamp:MM}/dd=!{timestamp:dd}/hh=!{timestamp:HH}/"
"""The arrival hour in UTC, the layout `FileSink` writes locally (SPEC §8, ADR-0003 G3)."""


class StreamingStack(cdk.Stack):
    def __init__(
        self, scope: Construct, construct_id: str, *, lake_bucket: s3.IBucket, **kwargs: Any
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)
        for source, stream_name in STREAMS.items():
            name = source.capitalize()
            stream = kinesis.Stream(
                self,
                f"{name}Stream",
                stream_name=stream_name,
                stream_mode=kinesis.StreamMode.PROVISIONED,
                shard_count=1,
                retention_period=cdk.Duration.hours(24),
                encryption=kinesis.StreamEncryption.MANAGED,
            )
            firehose.DeliveryStream(
                self,
                f"{name}ToBronze",
                delivery_stream_name=f"hirestream-{source}-to-bronze",
                source=firehose.KinesisStreamSource(stream),
                destination=firehose.S3Bucket(
                    lake_bucket,
                    data_output_prefix=f"bronze/{source}/{HOUR_PREFIX}",
                    error_output_prefix=(
                        f"bronze/_firehose_errors/{source}/!{{firehose:error-output-type}}/"
                        f"{HOUR_PREFIX}"
                    ),
                    compression=firehose.Compression.GZIP,
                    file_extension=".jsonl.gz",
                    buffering_interval=cdk.Duration.seconds(300),
                    buffering_size=cdk.Size.mebibytes(64),
                    # KinesisSink sends each event without a newline; Firehose would concatenate
                    # them, so it appends one and objects stay JSON Lines like FileSink's.
                    processors=[firehose.AppendDelimiterToRecordProcessor()],
                ),
            )
