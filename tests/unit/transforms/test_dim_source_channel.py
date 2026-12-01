"""gold.dim_source_channel (SPEC §10.2, ADR-0025)."""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from hirestream.generator.config import CHANNELS as GENERATOR_CHANNELS
from hirestream.transforms import dim_source_channel
from hirestream.transforms.common import keys


def test_the_channels_are_the_ones_the_generator_draws() -> None:
    # Like the reason codes: a channel added to the simulation must be added here, on purpose.
    assert {channel for channel, _ in dim_source_channel.CHANNELS} == GENERATOR_CHANNELS


def test_groups_keys_and_the_unknown_member(spark: SparkSession) -> None:
    rows = {r.channel: r for r in dim_source_channel.build(spark).collect()}
    assert rows.pop(None).asDict() == {
        "channel_key": keys.UNKNOWN,
        "channel": None,
        "channel_group": "unknown",
    }
    assert {c: r.channel_group for c, r in rows.items()} == {
        "career_site": "inbound",
        "referral": "referral",
        "sourced": "outbound",
        "agency": "outbound",
        "internal": "internal",
    }
    names = spark.createDataFrame([(c,) for c in rows], "channel string")
    hashed = {
        r.channel: r.k for r in names.select("channel", F.xxhash64("channel").alias("k")).collect()
    }
    assert {c: r.channel_key for c, r in rows.items()} == hashed  # a fact computes the same key
    assert keys.UNKNOWN not in hashed.values() and len(set(hashed.values())) == len(hashed)


def test_an_unknown_row_names_only_real_columns() -> None:
    with pytest.raises(ValueError, match="no such columns"):
        keys.unknown_row(dim_source_channel.SCHEMA, "channel_key", ["colour"])
