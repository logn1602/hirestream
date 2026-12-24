"""HirestreamStreaming: one small stream per source and a Firehose writing FileSink's layout."""

from typing import Any

from hirestream.cloud.aws import STREAMING_OUTPUTS
from hirestream.generator.sinks import SOURCE_DIRS
from infra.config import STREAMS
from infra.tests.conftest import as_list, joined, resources, statements, template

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


def test_firehose_may_only_add_objects_under_its_own_prefixes(
    templates: dict[str, dict[str, Any]],
) -> None:
    s3_statements = [
        s
        for s in statements(templates, STACK)
        if any(a.startswith("s3:") for a in as_list(s["Action"]))
    ]
    objects: dict[frozenset[str], set[str]] = {}
    for statement in s3_statements:
        actions = set(as_list(statement["Action"]))
        resources_ = [joined(r) for r in as_list(statement["Resource"])]
        if all("/" not in r for r in resources_):  # the bucket itself
            assert actions == {
                "s3:GetBucketLocation",
                "s3:ListBucket",
                "s3:ListBucketMultipartUploads",
            }
            continue
        assert actions == {"s3:PutObject", "s3:AbortMultipartUpload"}
        objects[frozenset(r.split("}", 1)[1] for r in resources_)] = actions
    assert set(objects) == {
        frozenset({f"/bronze/{source}/*", f"/bronze/_firehose_errors/{source}/*"})
        for source in STREAMS
    }


def test_the_live_tail_finds_each_stream_and_its_firehose(
    templates: dict[str, dict[str, Any]],
) -> None:
    found = template(templates, STACK)
    outputs = found.find_outputs("*")
    assert set(outputs) == set(STREAMING_OUTPUTS["HirestreamStreaming"])
    firehoses = found.find_resources("AWS::KinesisFirehose::DeliveryStream")
    streams = found.find_resources("AWS::Kinesis::Stream")
    for source in STREAMS:
        stream = outputs[f"{source.capitalize()}StreamName"]["Value"]["Ref"]
        firehose = outputs[f"{source.capitalize()}DeliveryStreamName"]["Value"]["Ref"]
        assert streams[stream]["Properties"]["Name"] == STREAMS[source]
        assert firehoses[firehose]["Properties"]["DeliveryStreamName"].split("-")[1] == source


def test_firehose_waits_for_its_role_policy(templates: dict[str, dict[str, Any]]) -> None:
    found = template(templates, STACK).find_resources("AWS::KinesisFirehose::DeliveryStream")
    for resource in found.values():
        assert any("FirehoseRoleDefaultPolicy" in d for d in resource["DependsOn"])
