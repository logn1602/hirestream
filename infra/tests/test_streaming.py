"""HirestreamStreaming: one small stream per source and a Firehose writing FileSink's layout."""

from typing import Any

from hirestream.generator.sinks import SOURCE_DIRS
from infra.config import STREAMS
from infra.tests.conftest import resources, template

STACK = "HirestreamStreaming"
HOURS = "yyyy=!{timestamp:yyyy}/mm=!{timestamp:MM}/dd=!{timestamp:dd}/hh=!{timestamp:HH}/"


def test_one_stream_per_bronze_source() -> None:
    assert set(STREAMS) == set(SOURCE_DIRS.values())


def test_streams_are_one_provisioned_shard_kept_24_hours(
    templates: dict[str, dict[str, Any]],
) -> None:
    found = list(resources(template(templates, STACK).find_resources("AWS::Kinesis::Stream")))
    assert sorted(p["Name"] for p in found) == sorted(STREAMS.values())
    for properties in found:
        assert properties["ShardCount"] == 1
        assert properties["RetentionPeriodHours"] == 24
        assert properties["StreamModeDetails"] == {"StreamMode": "PROVISIONED"}
        assert properties["StreamEncryption"]["EncryptionType"] == "KMS"


def test_firehose_lands_gzip_json_lines_by_arrival_hour(
    templates: dict[str, dict[str, Any]],
) -> None:
    found = template(templates, STACK).find_resources("AWS::KinesisFirehose::DeliveryStream")
    prefixes = set()
    for properties in resources(found):
        assert properties["DeliveryStreamType"] == "KinesisStreamAsSource"
        s3 = properties["ExtendedS3DestinationConfiguration"]
        source = s3["Prefix"].split("/")[1]
        prefixes.add(source)
        assert s3["Prefix"] == f"bronze/{source}/{HOURS}"
        assert s3["ErrorOutputPrefix"] == (
            f"bronze/_firehose_errors/{source}/!{{firehose:error-output-type}}/{HOURS}"
        )
        assert s3["CompressionFormat"] == "GZIP"
        assert s3["FileExtension"] == ".jsonl.gz"
        assert s3["BufferingHints"] == {"IntervalInSeconds": 300, "SizeInMBs": 64}
        processors = s3["ProcessingConfiguration"]["Processors"]
        assert [p["Type"] for p in processors] == ["AppendDelimiterToRecord"]
    assert prefixes == set(STREAMS)
