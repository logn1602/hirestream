"""gold.dim_source_channel: how an application reached the ATS (SPEC §10.2, ADR-0025).

The channels are the ATS's `applications.source_channel` values (SPEC §7.4); a test keeps them
in step with the generator's, as the reason codes are. `channel_key` is the surrogate key of the
channel, so a fact computes it from `source_channel` without a lookup.
"""

from __future__ import annotations

from typing import Final

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from hirestream.transforms.common import keys

TABLE: Final = "dim_source_channel"
KEY: Final = "channel_key"
NATURAL: Final = "channel"

# (channel, channel_group), SPEC §10.2.
CHANNELS: Final = (
    ("career_site", "inbound"),
    ("referral", "referral"),
    ("sourced", "outbound"),
    ("agency", "outbound"),
    ("internal", "internal"),
)

SCHEMA: Final = StructType(
    [
        StructField(KEY, LongType(), False),
        StructField(NATURAL, StringType()),
        StructField("channel_group", StringType()),
    ]
)


def build(spark: SparkSession) -> DataFrame:
    """The unknown member and one row per channel."""
    unknown = spark.createDataFrame([keys.unknown_row(SCHEMA, KEY, ["channel_group"])], SCHEMA)
    named = spark.createDataFrame(list(CHANNELS), "channel string, channel_group string")
    known = named.select(keys.surrogate(F.col(NATURAL)).alias(KEY), NATURAL, "channel_group")
    return unknown.unionByName(known)
