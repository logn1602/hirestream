import gzip
import os
from collections import Counter
from datetime import date, datetime
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import Observation, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, LongType, StringType, StructField, StructType

from hirestream.transforms.common.lake import LINE_SCHEMA, FileInfo, Lake, LakePaths, Tagged
from hirestream.transforms.common.lineage import ARRIVAL_TS, SOURCE_FILE, SOURCE_LINE
from hirestream.transforms.common.observed import observed_metrics

ARRIVAL_MS = 1_767_229_200_000  # 2026-01-01T01:00:00Z
TABLE = StructType(
    [
        StructField("event_id", StringType()),
        StructField("n", LongType()),
        StructField("event_date", DateType()),
    ]
)


def put(lake: Lake, key: str, lines: list[str], mtime_ms: int = ARRIVAL_MS) -> Path:
    """A bronze-style file at `key`: gzip when the key ends in .gz, with a set mtime."""
    path = Path(lake.paths.uri(key).removeprefix("file:"))
    path.parent.mkdir(parents=True, exist_ok=True)
    body = "".join(f"{line}\n" for line in lines).encode()
    path.write_bytes(gzip.compress(body, mtime=0) if key.endswith(".gz") else body)
    os.utime(path, ns=(mtime_ms * 1_000_000, mtime_ms * 1_000_000))
    return path


# -- LakePaths --------------------------------------------------------------------------------


def test_local_roots_become_absolute_file_uris(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    assert LakePaths.from_root("data/lake").root == f"file:{tmp_path}/data/lake"
    assert LakePaths.from_root(tmp_path / "lake/").root == f"file:{tmp_path}/lake"
    assert LakePaths.from_root(f"file://{tmp_path}/lake").root == f"file:{tmp_path}/lake"
    assert LakePaths.from_root(f"file:{tmp_path}/a/../lake").root == f"file:{tmp_path}/lake"


def test_object_store_roots_are_kept() -> None:
    paths = LakePaths.from_root("s3a://hirestream-lake/prefix/")
    assert paths.root == "s3a://hirestream-lake/prefix"
    assert paths.uri(paths.silver("scheduling_events")) == (
        "s3a://hirestream-lake/prefix/silver/scheduling_events"
    )
    with pytest.raises(ValueError, match="names no bucket"):
        LakePaths.from_root("s3a://")


def test_layer_keys_and_their_round_trip() -> None:
    paths = LakePaths.from_root("/lake")
    assert paths.bronze("scheduling") == "bronze/scheduling"
    assert paths.gold("fct_interview") == "gold/fct_interview"
    assert paths.quarantine("jobboard") == "quarantine/jobboard"
    assert paths.state("bronze_manifest", "scheduling") == "state/bronze_manifest/scheduling"
    assert paths.ops("dq_results", "r1", "silver") == "ops/dq_results/r1/silver"
    key = "bronze/hris/snapshot_date=2026-01-01/employees_20260101.csv.gz"
    assert paths.key(paths.uri(key)) == key


@pytest.mark.parametrize("key", ["", "/bronze", "bronze/", "bronze//x", "bronze/../state", "."])
def test_invalid_keys_are_rejected(key: str) -> None:
    with pytest.raises(ValueError, match="invalid lake key"):
        LakePaths.from_root("/lake").uri(key)


def test_unknown_layers_and_foreign_uris_are_rejected() -> None:
    paths = LakePaths.from_root("/lake")
    with pytest.raises(ValueError, match="unknown layer"):
        paths.layer("platinum", "x")
    for uri in ("file:/other/bronze", "file:/lake", "file:/lake/", "file:/lakehouse/x"):
        with pytest.raises(ValueError, match="not under the lake root"):
            paths.key(uri)


# -- filesystem -------------------------------------------------------------------------------


def test_list_files_skips_what_spark_skips(lake: Lake) -> None:
    prefix = lake.paths.bronze("scheduling")
    visible = [
        f"{prefix}/yyyy=2026/mm=01/dd=01/hh=01/part-00000.jsonl.gz",
        f"{prefix}/yyyy=2026/mm=01/dd=01/hh=00/part-00001.jsonl.gz",
        f"{prefix}/_partition=1/part-00000.jsonl.gz",  # "_" with "=" is a partition directory
    ]
    hidden = [
        f"{prefix}/yyyy=2026/mm=01/dd=01/hh=01/.part-00002.jsonl.gz.tmp",
        f"{prefix}/yyyy=2026/mm=01/dd=01/hh=01/_SUCCESS",
        f"{prefix}/_firehose_errors/part-00000.jsonl.gz",
    ]
    sizes = {}
    for i, key in enumerate(visible + hidden):
        sizes[key] = put(lake, key, ["{}"] * (i + 1), mtime_ms=ARRIVAL_MS + i).stat().st_size
    found = lake.list_files(prefix)
    assert [f.key for f in found] == sorted(visible)
    assert found[0] == FileInfo(visible[2], size=sizes[visible[2]], mtime_ms=ARRIVAL_MS + 2)
    assert lake.list_files(f"{prefix}/_firehose_errors")[0].key == hidden[2]  # asked for
    assert lake.list_files(lake.paths.bronze("jobboard")) == []


def test_state_files_are_written_once(lake: Lake) -> None:
    key = lake.paths.state("touched_partitions", "run-1.json")
    value = {"scheduling": ["2026-01-02", "2026-01-01"], "a": 1}
    assert not lake.exists(key)
    lake.write_new_json(key, value)
    assert lake.exists(key)
    assert lake.read_json(key) == value
    assert lake.read_text(key).startswith('{\n  "a": 1,')  # sorted keys: stable bytes
    with pytest.raises(FileExistsError):
        lake.write_new_json(key, {})
    assert lake.read_json(key) == value
    assert [f.key for f in lake.list_files(lake.paths.state())] == [key]  # no temp left behind


class _LateWriter:
    """A filesystem on which another writer creates the target after our existence check."""

    def __init__(self, fs: Any, target: Any) -> None:
        self._fs, self._target, self._checked = fs, target, False

    def exists(self, path: Any) -> bool:
        if path.equals(self._target) and not self._checked:
            self._checked = True
            return False
        return bool(self._fs.exists(path))

    def __getattr__(self, name: str) -> Any:
        return getattr(self._fs, name)


def test_a_writer_that_loses_the_race_clobbers_nothing(
    lake: Lake, monkeypatch: pytest.MonkeyPatch
) -> None:
    key = lake.paths.state("touched_partitions", "run-1.json")
    lake.write_new_json(key, {"winner": True})
    fs, path = lake._resolve(key)
    monkeypatch.setattr(lake, "_resolve", lambda _: (_LateWriter(fs, path), path))
    with pytest.raises(FileExistsError):
        lake.write_new_json(key, {"winner": False})
    monkeypatch.undo()
    assert lake.read_json(key) == {"winner": True}
    assert [f.key for f in lake.list_files(lake.paths.state())] == [key]


def test_a_local_lake_reads_without_a_tag_and_swaps_unconditionally(lake: Lake) -> None:
    key = lake.paths.state("current", "scheduling.json")
    assert lake.read_json_tagged(key) is None
    lake.swap_json(key, {"version": "v1"}, expected=None)
    first = lake.read_json_tagged(key)
    assert first == Tagged({"version": "v1"}, None)
    lake.swap_json(key, {"version": "v2"}, expected=first)
    # One writer locally: the caller compares, and the replace isn't conditional (ADR-0061).
    lake.swap_json(key, {"version": "v3"}, expected=first)
    assert lake.read_json(key) == {"version": "v3"}


# -- tables -----------------------------------------------------------------------------------


@pytest.mark.parametrize("root", ["lake", "my lake+1"])  # Spark URL-encodes the space
def test_read_lines_carries_key_line_and_arrival(
    spark: SparkSession, tmp_path: Path, root: str
) -> None:
    lake = Lake(spark, LakePaths.from_root(tmp_path / root))
    gz = "bronze/scheduling/yyyy=2026/mm=01/dd=01/hh=01/part-00000.jsonl.gz"
    plain = "bronze/scheduling/yyyy=2026/mm=01/dd=01/hh=01/part-00001.jsonl"
    put(lake, gz, ['{"a":1}', "not json"])
    put(lake, plain, ['{"a":2}'], mtime_ms=ARRIVAL_MS + 1500)
    rows = sorted(lake.read_lines([f.key for f in lake.list_files("bronze")]).collect())
    assert rows == [
        ("not json", gz, 2, datetime(2026, 1, 1, 1, 0)),
        ('{"a":1}', gz, 1, datetime(2026, 1, 1, 1, 0)),
        ('{"a":2}', plain, 1, datetime(2026, 1, 1, 1, 0, 1, 500_000)),
    ]


def test_line_numbers_follow_each_file_even_when_spark_splits_it(
    spark: SparkSession, lake: Lake
) -> None:
    plain = "bronze/scheduling/yyyy=2026/mm=01/dd=01/hh=01/part-00000.jsonl"
    gz = "bronze/scheduling/yyyy=2026/mm=01/dd=01/hh=01/part-00001.jsonl.gz"
    put(lake, plain, [f'{{"n":{n}}}' for n in range(1, 401)])
    put(lake, gz, [f'{{"n":{n}}}' for n in range(1, 51)])
    # Tiny splits: the plain file is read by many tasks, which Spark packs by size, not offset.
    spark.conf.set("spark.sql.files.maxPartitionBytes", "512")
    spark.conf.set("spark.sql.files.openCostInBytes", "0")
    try:
        assert spark.read.text(lake.paths.uri(plain)).rdd.getNumPartitions() > 5
        rows = lake.read_lines([plain, gz]).collect()
    finally:
        spark.conf.unset("spark.sql.files.maxPartitionBytes")
        spark.conf.unset("spark.sql.files.openCostInBytes")
    numbered = {(r[SOURCE_FILE], r[SOURCE_LINE]): r.value for r in rows}
    expected = {(plain, n): f'{{"n":{n}}}' for n in range(1, 401)}
    expected |= {(gz, n): f'{{"n":{n}}}' for n in range(1, 51)}
    assert numbered == expected


def test_line_numbers_survive_tiny_splits_several_to_a_task(
    spark: SparkSession, lake: Lake
) -> None:
    """read_lines numbers a line by its row id less its split's first id, plus the rows of the
    file's earlier splits (ADR-0023). Its risks, each made certain here: one task reading many
    splits of one file, splits with no line of their own, a line starting exactly on a split
    boundary, an empty line, a character cut in two by a boundary, and no final newline."""
    long_lines = "bronze/scheduling/yyyy=2026/mm=01/dd=01/hh=01/part-00000.jsonl"
    short_lines = "bronze/scheduling/yyyy=2026/mm=01/dd=01/hh=01/part-00001.jsonl"
    gz = "bronze/scheduling/yyyy=2026/mm=01/dd=01/hh=01/part-00002.jsonl.gz"
    split = 64
    rest = [("é" * (n % 9)) + ("x" * (n % 23)) + ("字" if n % 5 == 0 else "") for n in range(80)]
    rest[17] = ""  # an empty line
    # Line 1 and its newline fill the first split, so line 2 starts on a boundary. Line 2 then
    # covers the splits at 128 and 192 entirely: neither has a line of its own.
    lines_a = ["a" * (split - 1), "L" * 200, *rest]
    lines_b = [f'{{"n":{n}}}' for n in range(1, 121)]
    body_a = "\n".join(lines_a).encode()  # no final newline
    path_a = Path(lake.paths.uri(long_lines).removeprefix("file:"))
    path_a.parent.mkdir(parents=True, exist_ok=True)
    path_a.write_bytes(body_a)
    put(lake, short_lines, lines_b)
    put(lake, gz, lines_b[:30])
    boundaries = range(split, len(body_a), split)
    assert any(body_a[b] & 0xC0 == 0x80 for b in boundaries)  # a boundary inside a character

    confs = {
        "spark.sql.files.maxPartitionBytes": str(split),
        "spark.sql.files.openCostInBytes": "0",
        "spark.sql.files.maxPartitionNum": "2",  # repacks the splits: many to a task
    }
    for name, value in confs.items():
        spark.conf.set(name, value)
    try:
        uris = [lake.paths.uri(k) for k in (long_lines, short_lines, gz)]
        placed = (
            spark.read.text(uris)
            .select(
                F.spark_partition_id().alias("task"),
                "_metadata.file_path",
                "_metadata.file_block_start",
            )
            .distinct()
            .collect()
        )
        rows = lake.read_lines([long_lines, short_lines, gz]).collect()
    finally:
        for name in confs:
            spark.conf.unset(name)

    starts = {r.file_block_start for r in placed if r.file_path.endswith("part-00000.jsonl")}
    assert len(starts) > 20  # the file really was read in many splits
    assert {0, 4 * split}.issubset(starts)  # line 3 is the first of the split at 256
    assert starts.isdisjoint({2 * split, 3 * split})  # inside line 2: no line of their own
    per_task = Counter((r.task, r.file_path) for r in placed)
    assert max(per_task.values()) > 10  # one task read many splits of one file

    numbered = [(r[SOURCE_FILE], r[SOURCE_LINE], r.value) for r in rows]
    expected = [(long_lines, n, line) for n, line in enumerate(lines_a, start=1)]
    expected += [(short_lines, n, line) for n, line in enumerate(lines_b, start=1)]
    expected += [(gz, n, line) for n, line in enumerate(lines_b[:30], start=1)]
    assert sorted(numbered) == sorted(expected)  # every line once, with its real number


def test_read_lines_of_nothing_is_empty(lake: Lake) -> None:
    df = lake.read_lines([])
    assert df.schema == LINE_SCHEMA
    assert df.columns == ["value", SOURCE_FILE, SOURCE_LINE, ARRIVAL_TS]
    assert df.count() == 0


def test_read_parquet_before_the_first_write_is_empty(lake: Lake) -> None:
    df = lake.read_parquet(lake.paths.silver("missing"), TABLE)
    assert df.schema == TABLE
    assert df.count() == 0


def test_write_partitioned_replaces_only_the_partitions_it_writes(
    spark: SparkSession, lake: Lake
) -> None:
    key = lake.paths.silver("events")
    day1, day2, day3 = date(2026, 1, 1), date(2026, 1, 2), date(2026, 1, 3)
    first = [("a", 1, day1), ("b", 2, day2), ("c", 3, day2)]
    lake.write_partitioned(spark.createDataFrame(first, TABLE), key, ["event_date"], ["event_id"])
    rerun = [("c", 30, day2), ("b", 20, day2), ("d", 4, day3)]
    lake.write_partitioned(spark.createDataFrame(rerun, TABLE), key, ["event_date"], ["event_id"])

    rows = lake.read_parquet(key, TABLE).collect()
    assert sorted(rows) == [("a", 1, day1), ("b", 20, day2), ("c", 30, day2), ("d", 4, day3)]
    files = [f.key for f in lake.list_files(key)]
    assert [k.split("/")[2] for k in files] == [f"event_date={d}" for d in (day1, day2, day3)]
    part = spark.read.parquet(lake.paths.uri(files[1]))
    assert [r.event_id for r in part.collect()] == ["b", "c"]  # one file, rows sorted


def test_write_partitioned_over_more_tasks_keeps_the_layout(
    spark: SparkSession, lake: Lake
) -> None:
    key = lake.paths.silver("events")
    days = [date(2026, 1, d) for d in range(1, 8)]
    rows = [(f"e{d.day}{n}", n, d) for d in days for n in (2, 1)]
    df = spark.createDataFrame(rows, TABLE)
    lake.write_partitioned(df, key, ["event_date"], ["event_id"], tasks=20)
    files = [f.key for f in lake.list_files(key)]
    assert [k.split("/")[2] for k in files] == [f"event_date={d}" for d in days]  # one file each
    part = spark.read.parquet(lake.paths.uri(files[0]))
    assert [r.event_id for r in part.collect()] == ["e11", "e12"]  # sorted within the file


def test_write_partitioned_observes_the_rows_it_writes(spark: SparkSession, lake: Lake) -> None:
    days = [date(2026, 1, 1), date(2026, 1, 2)]
    df = spark.createDataFrame([("a", 1, days[0]), ("b", 2, days[1]), ("c", 3, days[1])], TABLE)
    seen = Observation("written")
    metrics = [F.count(F.lit(1)).alias("rows"), F.collect_set("event_date").alias("dates")]
    lake.write_partitioned(
        df, lake.paths.silver("events"), ["event_date"], ["event_id"], observe=(seen, metrics)
    )
    found = observed_metrics(seen, {"rows": 0, "dates": []})
    assert found["rows"] == 3 and sorted(found["dates"]) == days


def test_write_partitioned_needs_partition_columns(spark: SparkSession, lake: Lake) -> None:
    df = spark.createDataFrame([], TABLE)
    with pytest.raises(ValueError, match="replace the whole table"):
        lake.write_partitioned(df, lake.paths.silver("events"), [])


def test_list_files_takes_several_prefixes_and_skips_missing_ones(lake: Lake) -> None:
    keys = [
        f"bronze/scheduling/yyyy=2026/mm=01/dd=0{d}/hh=00/part-00000.jsonl.gz" for d in (1, 2, 3)
    ]
    for key in keys:
        put(lake, key, ["{}"])
    day = "bronze/scheduling/yyyy=2026/mm=01/dd=0{}"
    found = lake.list_files([day.format(3), day.format(1), day.format(9), keys[0]])
    assert [f.key for f in found] == [keys[0], keys[2]]  # sorted, each once


def test_write_once_json_accepts_only_the_same_value_again(lake: Lake) -> None:
    key = lake.paths.state("touched_partitions", "run-1", "scheduling.json")
    lake.write_once_json(key, {"event_dates": ["2026-01-01"]})
    lake.write_once_json(key, {"event_dates": ["2026-01-01"]})  # a retry: no-op
    with pytest.raises(FileExistsError):
        lake.write_once_json(key, {"event_dates": []})
    assert lake.read_json(key) == {"event_dates": ["2026-01-01"]}


def test_delete_tree_removes_derived_data_and_refuses_bronze(lake: Lake) -> None:
    table = lake.paths.silver("events")
    put(lake, f"{table}/event_date=2026-01-01/part-0.parquet", ["x"])
    lake.delete_tree(table)
    assert not lake.exists(table)
    lake.delete_tree(table)  # already gone: fine
    put(lake, "bronze/scheduling/part-0.jsonl.gz", ["{}"])
    with pytest.raises(PermissionError, match="refusing to delete 'bronze/scheduling'"):
        lake.delete_tree("bronze/scheduling")
    with pytest.raises(PermissionError, match="refusing to delete 'ops/dq_results'"):
        lake.delete_tree("ops/dq_results")  # DQ results are a record: append-only too
    assert lake.exists("bronze/scheduling/part-0.jsonl.gz")


def test_write_new_parquet_needs_no_sort_columns(spark: SparkSession, lake: Lake) -> None:
    schema = StructType([StructField("id", LongType())])
    lake.write_new_parquet(spark.createDataFrame([(2,), (1,)], schema), "bronze/ats/x/extract_ts=1")
    assert lake.read_parquet("bronze/ats/x/extract_ts=1", schema).count() == 2


def test_write_new_parquet_lands_one_sorted_file_once(spark: SparkSession, lake: Lake) -> None:
    schema = StructType([StructField("id", LongType()), StructField("v", StringType())])
    df = spark.createDataFrame([(3, "c"), (1, "a"), (2, "b")], schema).repartition(3)
    key = "bronze/ats/offers/extract_ts=20261103T142501Z"
    lake.write_new_parquet(df, key, sort_by=["id"])
    files = [f for f in lake.list_files(key) if f.key.endswith(".parquet")]
    assert len(files) == 1
    back = spark.read.parquet(lake.paths.uri(files[0].key)).collect()
    assert [r.id for r in back] == [1, 2, 3]
    with pytest.raises(FileExistsError):
        lake.write_new_parquet(df, key)


def test_read_json_files_reads_a_history_in_key_order(lake: Lake) -> None:
    for name in ("b", "a", "c"):
        lake.write_new_json(f"state/history/{name}.json", {"name": name})
    lake.write_new_text("state/history/notes.txt", "not json")
    assert lake.read_json_files("state/history") == [{"name": n} for n in "abc"]
    assert lake.read_json_files("state/nothing-here") == []


ROW = StructType([StructField("id", LongType()), StructField("v", StringType())])


def test_read_parquet_partitions_reads_only_the_named_directories(
    spark: SparkSession, lake: Lake
) -> None:
    base = "bronze/ats/offers"
    for value, data in (("1", [(1, "a"), (2, "b")]), ("2", [(3, "c")]), ("9", [(9, "z")])):
        lake.write_new_parquet(spark.createDataFrame(data, ROW), f"{base}/extract_ts={value}")
    df = lake.read_parquet_partitions(base, "extract_ts", ["1", "2"], ROW)
    assert df.columns == ["id", "v", "extract_ts", "_file_name"]
    rows = df.orderBy("id").collect()
    assert [(r.id, r.v, r.extract_ts) for r in rows] == [
        (1, "a", "1"),
        (2, "b", "1"),
        (3, "c", "2"),
    ]
    file = rows[0]._file_name
    assert file.startswith("part-") and file.endswith(".parquet")
    assert lake.exists(f"{base}/extract_ts=1/{file}")  # extract_ts=9 is never read
    empty = lake.read_parquet_partitions(base, "extract_ts", [], ROW)
    assert empty.columns == df.columns and empty.count() == 0


def test_write_table_replaces_the_whole_table(spark: SparkSession, lake: Lake) -> None:
    key = "silver/table"
    first = spark.createDataFrame([(3, "c"), (1, "a"), (2, "b")], ROW)
    assert lake.write_table(first, key, sort_by=["id"]) == 3  # counted by the write itself
    second = spark.createDataFrame([(5, "e"), (4, "d")], ROW).repartition(2)
    assert lake.write_table(second, key, sort_by=["id"]) == 2
    files = [f for f in lake.list_files(key) if f.key.endswith(".parquet")]
    assert len(files) == 1  # the first write is gone, and the second is one file
    back = spark.read.parquet(lake.paths.uri(files[0].key)).collect()
    assert [r.id for r in back] == [4, 5]


def test_write_table_drops_partitions_the_new_rows_lack(spark: SparkSession, lake: Lake) -> None:
    schema = StructType([StructField("id", LongType()), StructField("d", DateType())])
    key = "silver/parted"
    rows = [(2, date(2025, 1, 1)), (1, date(2025, 1, 1)), (3, date(2025, 1, 2))]
    lake.write_table(spark.createDataFrame(rows, schema), key, partition_by=["d"], sort_by=["id"])
    lake.write_table(
        spark.createDataFrame(rows[:2], schema), key, partition_by=["d"], sort_by=["id"]
    )
    files = [f.key for f in lake.list_files(key) if f.key.endswith(".parquet")]
    assert [f.split("/")[2] for f in files] == ["d=2025-01-01"]  # 2025-01-02 is gone (static)
    back = spark.read.parquet(lake.paths.uri(key)).collect()
    assert [r.id for r in back] == [1, 2]


def test_write_table_of_no_rows_counts_zero(spark: SparkSession, lake: Lake) -> None:
    schema = StructType([StructField("id", LongType()), StructField("d", DateType())])
    empty = spark.createDataFrame([], schema)
    assert lake.write_table(empty, "silver/none", sort_by=["id"]) == 0
    assert lake.write_table(empty, "silver/none_parted", partition_by=["d"], sort_by=["id"]) == 0
    assert lake.read_parquet("silver/none_parted", schema).count() == 0


def test_write_table_over_more_tasks_keeps_the_layout(spark: SparkSession, lake: Lake) -> None:
    key = lake.paths.silver("events")
    days = [date(2026, 1, d) for d in range(1, 8)]
    rows = [(f"e{d.day}{n}", n, d) for d in days for n in (2, 1)]
    written = lake.write_table(
        spark.createDataFrame(rows, TABLE), key, ["event_date"], ["event_id"], tasks=20
    )
    files = [f.key for f in lake.list_files(key)]
    assert written == len(rows)
    assert [k.split("/")[2] for k in files] == [f"event_date={d}" for d in days]  # one file each
    part = spark.read.parquet(lake.paths.uri(files[0]))
    assert [r.event_id for r in part.collect()] == ["e11", "e12"]  # sorted within the file
