"""HirestreamStreaming: a Kinesis stream and a Firehose into bronze per event source (SPEC §16).

Deployed only for T4.6's live-tail session, so idle shards never sit billing.
"""

from typing import Any

import aws_cdk as cdk
from aws_cdk import aws_iam as iam
from aws_cdk import aws_kinesis as kinesis
from aws_cdk import aws_kinesisfirehose as firehose
from aws_cdk import aws_logs as logs
from aws_cdk import aws_s3 as s3
from constructs import Construct

from infra.config import STREAMS

HOUR_PREFIX = "yyyy=!{timestamp:yyyy}/mm=!{timestamp:MM}/dd=!{timestamp:dd}/hh=!{timestamp:HH}/"
"""The arrival hour in UTC, the layout `FileSink` writes locally (SPEC §8, ADR-0003 G3)."""

Delivery = firehose.CfnDeliveryStream


class StreamingStack(cdk.Stack):
    def __init__(
        self, scope: Construct, construct_id: str, *, lake_bucket: s3.IBucket, **kwargs: Any
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)
        for source, stream_name in STREAMS.items():
            self._source(source, stream_name, lake_bucket)

    def _source(self, source: str, stream_name: str, lake_bucket: s3.IBucket) -> None:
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
        prefix = f"bronze/{source}/"
        errors = f"bronze/_firehose_errors/{source}/"
        # The L2 DeliveryStream grants read, write and delete on the whole bucket. This role may
        # only add objects under its own source's prefixes: no reading, no silver or gold.
        role = iam.Role(
            self,
            f"{name}FirehoseRole",
            description=f"Firehose delivers {source} events from Kinesis into bronze",
            assumed_by=iam.ServicePrincipal(
                "firehose.amazonaws.com",
                conditions={"StringEquals": {"aws:SourceAccount": self.account}},
            ),
        )
        stream.grant_read(role)
        role.add_to_policy(
            iam.PolicyStatement(
                actions=["s3:PutObject", "s3:AbortMultipartUpload"],
                resources=[
                    lake_bucket.arn_for_objects(f"{prefix}*"),
                    lake_bucket.arn_for_objects(f"{errors}*"),
                ],
            )
        )
        role.add_to_policy(
            iam.PolicyStatement(
                actions=["s3:GetBucketLocation", "s3:ListBucket", "s3:ListBucketMultipartUploads"],
                resources=[lake_bucket.bucket_arn],
            )
        )
        log_group = logs.LogGroup(
            self, f"{name}FirehoseLogs", retention=logs.RetentionDays.ONE_WEEK
        )
        log_stream = log_group.add_stream("S3Delivery")
        log_group.grant_write(role)

        delivery = Delivery(
            self,
            f"{name}ToBronze",
            delivery_stream_name=f"hirestream-{source}-to-bronze",
            delivery_stream_type="KinesisStreamAsSource",
            kinesis_stream_source_configuration=Delivery.KinesisStreamSourceConfigurationProperty(
                kinesis_stream_arn=stream.stream_arn, role_arn=role.role_arn
            ),
            extended_s3_destination_configuration=Delivery.ExtendedS3DestinationConfigurationProperty(
                bucket_arn=lake_bucket.bucket_arn,
                role_arn=role.role_arn,
                prefix=f"{prefix}{HOUR_PREFIX}",
                error_output_prefix=f"{errors}!{{firehose:error-output-type}}/{HOUR_PREFIX}",
                compression_format="GZIP",
                file_extension=".jsonl.gz",
                buffering_hints=Delivery.BufferingHintsProperty(
                    interval_in_seconds=300, size_in_m_bs=64
                ),
                # KinesisSink sends each event without a newline; Firehose would concatenate
                # them, so it appends one and objects stay JSON Lines like FileSink's.
                processing_configuration=Delivery.ProcessingConfigurationProperty(
                    enabled=True,
                    processors=[Delivery.ProcessorProperty(type="AppendDelimiterToRecord")],
                ),
                cloud_watch_logging_options=Delivery.CloudWatchLoggingOptionsProperty(
                    enabled=True,
                    log_group_name=log_group.log_group_name,
                    log_stream_name=log_stream.log_stream_name,
                ),
            ),
        )
        # Firehose checks its role's access when it is created, so the policy must exist first.
        delivery.node.add_dependency(role)
        # `hirestream cloud live-tail` sends to the one and watches the other (ADR-0065).
        cdk.CfnOutput(self, f"{name}StreamName", value=stream.stream_name)
        cdk.CfnOutput(self, f"{name}DeliveryStreamName", value=delivery.ref)
