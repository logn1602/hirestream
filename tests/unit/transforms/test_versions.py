"""Versioned tables (ADR-0024): the pointer, publishing, pruning, and how readers must find a
version: by its own folder, never by scanning the table's root."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow.dataset as ds
import pytest
from pyspark.sql import SparkSession

from hirestream.transforms import silver_scheduling
from hirestream.transforms.common import stream_silver, versions
from hirestream.transforms.common.lake import Lake, LakePaths
from hirestream.transforms.common.lineage import RunContext
from hirestream.transforms.common.versions import Version, VersionConflictError
from tests.unit.transforms.bronze import event_at, put_object

H1 = datetime(2025, 3, 1, 10, tzinfo=UTC)
A, B, C = Version("a"), Version("b"), Version("c")


@pytest.fixture
def lake(spark: SparkSession, tmp_path: Path) -> Lake:
    return Lake(spark, LakePaths.from_root(tmp_path))


def local(lake: Lake, key: str) -> Path:
    return Path(lake.paths.uri(key).removeprefix("file:"))


def test_replace_json_swaps_the_whole_file_and_leaves_no_temp(lake: Lake) -> None:
    key = "state/current/x.json"
    lake.replace_json(key, {"version": "a"})
    lake.replace_json(key, {"version": "b"})
    assert lake.read_json(key) == {"version": "b"}
    assert sorted(p.name for p in local(lake, key).parent.iterdir()) == ["x.json"]


def test_replace_json_drops_a_stale_hadoop_checksum(lake: Lake) -> None:
    key = "state/current/x.json"
    lake.write_new_json(key, {"version": "a"})  # through Hadoop, which writes .x.json.crc
    assert local(lake, "state/current/.x.json.crc").exists()
    lake.replace_json(key, {"version": "b"})
    assert lake.read_json(key) == {"version": "b"}  # a stale checksum would fail this read


def test_children_lists_hidden_names_and_nothing_for_a_missing_folder(lake: Lake) -> None:
    for name in ("_v_a", "_v_b", "event_date=2025-03-01"):
        local(lake, f"silver/t/{name}").mkdir(parents=True)
    assert lake.children("silver/t") == ["_v_a", "_v_b", "event_date=2025-03-01"]
    assert lake.children("silver/missing") == []


def test_a_source_that_never_published_reads_as_empty(spark: SparkSession, lake: Lake) -> None:
    rows = spark.createDataFrame([(1,)], "n int")
    rows.write.parquet(lake.paths.uri("silver/t/_v_a"))  # written, never published
    assert versions.live_key(lake, "s", "silver/t") is None
    assert versions.read_live(lake, "s", "silver/t", rows.schema).count() == 0


def test_publish_moves_the_pointer_and_refuses_if_it_moved_meanwhile(lake: Lake) -> None:
    assert versions.live(lake, "s") is None
    versions.publish(lake, "s", A, replacing=None)
    versions.publish(lake, "s", B, replacing=A)
    assert versions.live(lake, "s") == B
    assert lake.read_json(versions.pointer_key(lake, "s")) == {
        "source": "s",
        "version": "b",
        "previous": "a",
    }
    with pytest.raises(VersionConflictError, match="the live version is 'b', not 'a'"):
        versions.publish(lake, "s", C, replacing=A)  # started when a was live
    assert versions.live(lake, "s") == B


def test_target_empties_a_new_version_and_never_the_live_one(lake: Lake) -> None:
    local(lake, "silver/t/_v_b/stale").mkdir(parents=True)  # left by a crashed attempt
    assert versions.target(lake, ["silver/t"], "b", A, new=True) == B
    assert lake.children("silver/t") == []
    assert versions.target(lake, ["silver/t"], "c", A, new=False) == A  # incremental
    assert versions.target(lake, ["silver/t"], "c", None, new=False) == C  # the first run
    with pytest.raises(VersionConflictError, match="its own live version"):
        versions.target(lake, ["silver/t"], "a", A, new=True)


def test_prune_keeps_only_the_named_versions(lake: Lake) -> None:
    for name in ("_v_a", "_v_b", "_v_c", "event_date=2025-03-01"):  # the last predates versions
        local(lake, f"silver/t/{name}").mkdir(parents=True)
    versions.prune(lake, ["silver/t", "silver/missing"], keep=(C, B, None))
    assert lake.children("silver/t") == ["_v_b", "_v_c"]


def test_require_versioned_refuses_files_outside_any_version(lake: Lake) -> None:
    local(lake, "silver/t/_v_a").mkdir(parents=True)
    versions.require_versioned(lake, ["silver/t", "silver/missing"])
    local(lake, "silver/t/event_date=2025-03-01").mkdir(parents=True)
    with pytest.raises(versions.UnversionedTablesError, match="'event_date=2025-03-01'"):
        versions.require_versioned(lake, ["silver/t"])


def test_scanning_a_tables_root_finds_no_version_in_either_engine(
    spark: SparkSession, lake: Lake
) -> None:
    rows = spark.createDataFrame([(1,), (2,)], "n int")
    for name in ("_v_a", "_v_b"):
        rows.write.parquet(lake.paths.uri(f"silver/t/{name}"))
    # Spark and pyarrow skip names starting with "_": an accidental read of the root comes back
    # empty, never as every version at once.
    assert lake.read_parquet("silver/t", rows.schema).count() == 0
    assert ds.dataset(local(lake, "silver/t"), format="parquet").count_rows() == 0
    # Why the folder has no "=": Spark reads "_v=a" as a partition column, so the root would
    # hold both versions' rows, two copies of the table.
    for name in ("_v=a", "_v=b"):
        rows.write.parquet(lake.paths.uri(f"silver/u/{name}"))
    both = spark.read.parquet(lake.paths.uri("silver/u"))
    assert ("_v" in both.columns, both.count()) == (True, 4)


def test_the_local_load_path_reads_a_version_at_its_own_prefix(
    spark: SparkSession, lake: Lake
) -> None:
    source = silver_scheduling.stream_source(spark)
    next_day = H1 + timedelta(hours=14)  # 2025-03-02T00:00Z
    first, second = event_at(H1 + timedelta(minutes=5)), event_at(next_day + timedelta(minutes=5))
    put_object(lake, H1, [first, '{"event_id": "trunc'])
    put_object(lake, next_day, [second])
    stream_silver.run(
        lake, source, RunContext("b1", H1), mode="bulk", as_of=H1 + timedelta(days=2), window=2
    )
    root = lake.paths.silver(source.table)
    key = versions.live_key(lake, "scheduling", root)
    assert key == f"{root}/_v_b1"
    # SPEC §11's local load scans gold Parquet with pyarrow. Pointed at the version itself, it
    # sees the hive partitions below; pointed at the table's root, it sees nothing at all.
    found = ds.dataset(local(lake, key), format="parquet", partitioning="hive").to_table()
    by_id = dict(zip(found["event_id"].to_pylist(), found["event_date"].to_pylist(), strict=True))
    assert by_id == {
        first["event_id"]: "2025-03-01",
        second["event_id"]: "2025-03-02",
    }
    assert ds.dataset(local(lake, root), format="parquet").count_rows() == 0
    spark_rows = versions.read_live(lake, "scheduling", root, source.schema).collect()
    assert {r.event_id: r.event_date.isoformat() for r in spark_rows} == by_id
