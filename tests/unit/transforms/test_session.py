import os
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

from hirestream.transforms.common.session import (
    DATA_SOURCE_LOGGER,
    IGNORED_PATHS_WARNING,
    LAUNCH_CONFS,
    PIPELINE_CONFS,
    SparkSessionError,
    SparkSettings,
    build_spark_session,
    drop_ignored_paths_warning,
    jvm,
    jvm_default_timezone,
    launch_confs,
    pin_utc_process_timezone,
    session_confs,
    verify_session,
)
from tests.conftest import TEST_SPARK


def test_session_has_every_pipeline_setting(spark: SparkSession) -> None:
    for key, value in PIPELINE_CONFS.items():
        assert spark.conf.get(key) == value
    assert spark.conf.get("spark.sql.shuffle.partitions") == "2"


def test_driver_jvm_and_python_workers_agree_on_utc(spark: SparkSession) -> None:
    assert jvm_default_timezone(spark) == "UTC"
    df = spark.sql("SELECT timestamp'2026-01-01 00:00:00' AS ts")
    assert df.first() == (datetime(2026, 1, 1, 0, 0),)  # driver: collected in UTC
    hour = F.udf(lambda ts: ts.hour, IntegerType())  # a Python worker converts it
    assert df.select(hour("ts")).first() == (0,)


def test_settings_are_identical_in_both_modes_except_sizing() -> None:
    local, emr = SparkSettings(mode="local"), SparkSettings(mode="emr")
    assert session_confs(local) == session_confs(emr)
    assert launch_confs(local) == {**LAUNCH_CONFS, "spark.ui.enabled": "false"}
    assert launch_confs(emr) == dict(LAUNCH_CONFS)  # master and sizing come from EMR / submit
    sized = SparkSettings(shuffle_partitions=3, driver_memory="2g", ui_enabled=True)
    assert session_confs(sized)["spark.sql.shuffle.partitions"] == "3"
    assert launch_confs(sized)["spark.driver.memory"] == "2g"
    assert launch_confs(sized)["spark.ui.enabled"] == "true"


@pytest.mark.parametrize(
    "key", ["spark.sql.ansi.enabled", "spark.sql.shuffle.partitions", *LAUNCH_CONFS]
)
def test_extra_confs_cannot_override_pipeline_settings(key: str) -> None:
    with pytest.raises(ValueError, match="may not override"):
        SparkSettings(extra_confs={key: "x"})


def test_extra_confs_reach_the_builder() -> None:
    settings = SparkSettings(extra_confs={"spark.sql.adaptive.enabled": "false"})
    assert session_confs(settings)["spark.sql.adaptive.enabled"] == "false"


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [({"mode": "yarn"}, "mode must be"), ({"shuffle_partitions": 0}, "must be positive")],
)
def test_settings_reject_bad_values(kwargs: dict[str, object], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        SparkSettings(**kwargs)  # type: ignore[arg-type]


def test_verify_rejects_a_session_that_drifted(spark: SparkSession) -> None:
    spark.conf.set("spark.sql.ansi.enabled", "false")
    try:
        with pytest.raises(SparkSessionError, match=r"spark\.sql\.ansi\.enabled='false'"):
            verify_session(spark)
    finally:
        spark.conf.set("spark.sql.ansi.enabled", "true")
    verify_session(spark)


def test_verify_rejects_a_jvm_outside_utc(spark: SparkSession) -> None:
    # What a cluster would look like if spark-submit lost launch_confs() (T4.3).
    zone = jvm(spark).java.util.TimeZone
    zone.setDefault(zone.getTimeZone("America/New_York"))
    try:
        with pytest.raises(SparkSessionError, match="JVM default timezone 'America/New_York'"):
            verify_session(spark)
    finally:
        zone.setDefault(zone.getTimeZone("UTC"))
    verify_session(spark)


def test_emr_mode_joins_the_running_session(spark: SparkSession) -> None:
    # On EMR the session is created by spark-submit; the factory only applies and verifies.
    emr = SparkSettings(mode="emr", shuffle_partitions=TEST_SPARK.shuffle_partitions)
    assert build_spark_session(emr) is spark


def test_pin_utc_process_timezone() -> None:
    os.environ["TZ"] = "America/New_York"
    time.tzset()
    try:
        assert time.localtime(0).tm_hour == 19  # 1970-01-01T00:00Z in New York
    finally:
        pin_utc_process_timezone()
    assert time.localtime(0).tm_hour == 0
    assert time.tzname == ("UTC", "UTC")


@contextmanager
def data_source_log(spark: SparkSession) -> Iterator[Any]:
    """What Spark's DataSource logger writes while the block runs, after its filters."""
    core = jvm(spark).org.apache.logging.log4j.core
    writer = jvm(spark).java.io.StringWriter()
    layout = core.layout.PatternLayout.newBuilder().withPattern("%m%n").build()
    name = "test-data-source"
    appender = (
        core.appender.WriterAppender.newBuilder()
        .setName(name)
        .setTarget(writer)
        .setLayout(layout)
        .build()
    )
    appender.start()
    context = core.LoggerContext.getContext(False)
    logger = context.getConfiguration().getLoggerConfig(DATA_SOURCE_LOGGER)
    logger.addAppender(appender, None, None)
    context.updateLoggers()
    try:
        yield writer
    finally:
        logger.removeAppender(name)
        appender.stop()
        context.updateLoggers()


def test_reading_a_table_version_logs_no_ignored_paths_warning(
    spark: SparkSession, tmp_path: Path
) -> None:
    version = str(tmp_path / "table" / "_v_r1")  # a hidden name, as every version's is
    spark.range(3).write.parquet(version)
    other = "Multiple sources found for parquet"  # another message DataSource has
    with data_source_log(spark) as log:
        assert spark.read.parquet(version).count() == 3
        jvm(spark).org.apache.logging.log4j.LogManager.getLogger(DATA_SOURCE_LOGGER).warn(other)
    text = str(log.toString())
    assert IGNORED_PATHS_WARNING not in text
    assert other in text  # the logger itself still speaks


def test_the_warning_filter_is_added_once(spark: SparkSession) -> None:
    drop_ignored_paths_warning(spark)  # the session added it already
    core = jvm(spark).org.apache.logging.log4j.core
    config = core.LoggerContext.getContext(False).getConfiguration()
    logger = config.getLoggerConfig(DATA_SOURCE_LOGGER)
    assert str(logger.getName()) == DATA_SOURCE_LOGGER
    assert str(logger.getFilter()).count(IGNORED_PATHS_WARNING) == 1


def test_a_data_source_logger_configured_elsewhere_gets_the_filter(spark: SparkSession) -> None:
    core = jvm(spark).org.apache.logging.log4j.core
    config = core.LoggerContext.getContext(False).getConfiguration()
    logger = config.getLoggerConfig(DATA_SOURCE_LOGGER)
    try:
        logger.removeFilter(logger.getFilter())  # as if a log4j2 file had set the logger up
        assert IGNORED_PATHS_WARNING not in str(logger.getFilter())
        drop_ignored_paths_warning(spark)
        assert str(logger.getFilter()).count(IGNORED_PATHS_WARNING) == 1
    finally:
        drop_ignored_paths_warning(spark)  # leave the session as it was
