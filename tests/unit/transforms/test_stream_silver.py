"""The stream silver runner on hand-made scheduling bronze. One module-scoped history drives most
tests: three hourly batches, a late object, a retried run and a crashed one, then a bulk rebuild of
the same bronze in a second lake. Each run is a dozen small Spark jobs, so runs are shared.

Bulk and incremental runs write through separate code (`_rebuild`, `_merge`), so the history
records which one each run used: incremental runs equalling one bulk run is what keeps the two
from drifting apart. Every run in it also runs with caching disabled (ADR-0019, amended
2026-11-30)."""

import re
import shutil
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, NoReturn

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.classic.dataframe import DataFrame as ClassicDataFrame

from hirestream.transforms import silver_jobboard, silver_scheduling
from hirestream.transforms.common import manifest, stream_silver, versions
from hirestream.transforms.common.lake import FileInfo, Lake, LakePaths
from hirestream.transforms.common.lineage import RunContext, content_fingerprint
from hirestream.transforms.common.manifest import BronzeChangedError, Mode
from hirestream.transforms.common.stream_silver import SilverRun, StreamSource, dedup_partitions
from tests.unit.transforms import live
from tests.unit.transforms.bronze import event_at, example, put_object, view_at
from tests.unit.transforms.plans import optimized_plan

H1 = datetime(2025, 3, 1, 10, tzinfo=UTC)
H2 = H1 + timedelta(hours=1)
H3 = datetime(2025, 3, 2, 0, tzinfo=UTC)  # the next UTC day
STARTED = datetime(2026, 1, 1, tzinfo=UTC)


@dataclass
class History:
    lake: Lake
    bulk_lake: Lake
    source: StreamSource
    events: dict[str, dict[str, Any]]
    keys: dict[str, str]
    runs: dict[str, SilverRun]
    fingerprints: dict[str, tuple[str, str]]  # moment -> (silver, quarantine)
    writers: dict[str, tuple[str, ...]]  # run -> the writers it called: "bulk", "incremental"


def refusing(why: str) -> Callable[..., NoReturn]:
    def refuse(*args: object, **kwargs: object) -> NoReturn:
        raise AssertionError(why)

    return refuse


refuse_to_cache = refusing("stream silver must not cache a frame (ADR-0019, amended 2026-11-30)")


def recording(writer: Callable[..., Any], label: str, log: list[str]) -> Callable[..., Any]:
    def recorded(*args: Any, **kwargs: Any) -> Any:
        log.append(label)
        return writer(*args, **kwargs)

    return recorded


def run(
    lake: Lake, source: StreamSource, run_id: str, mode: Mode, as_of: datetime, window: int = 2
) -> SilverRun:
    return stream_silver.run(
        lake,
        source,
        RunContext(run_id, STARTED),
        mode=mode,
        as_of=as_of,
        window=window,
    )


def tables(lake: Lake, source: StreamSource) -> tuple[str, str]:
    silver = live.table(lake, source.name, lake.paths.silver(source.table), source.schema)
    quarantine = lake.paths.quarantine(source.name)
    rejected = live.table(lake, source.name, quarantine, source.quarantine_schema)
    return content_fingerprint(silver), content_fingerprint(rejected)


@pytest.fixture(scope="module")
def history(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> History:
    with pytest.MonkeyPatch.context() as mp:
        for method in ("persist", "cache"):
            mp.setattr(ClassicDataFrame, method, refuse_to_cache)
        with pytest.raises(AssertionError, match="must not cache"):
            spark.range(1).cache()  # the guard bites the frames Spark really returns
        log: list[str] = []
        mp.setattr(stream_silver, "_rebuild", recording(stream_silver._rebuild, "bulk", log))
        mp.setattr(stream_silver, "_merge", recording(stream_silver._merge, "incremental", log))
        return _history(spark, tmp_path_factory, log)


def _history(
    spark: SparkSession, tmp_path_factory: pytest.TempPathFactory, log: list[str]
) -> History:
    writers: dict[str, tuple[str, ...]] = {}

    def track(name: str, result: SilverRun) -> SilverRun:
        """`result` as runs[name], noting the writers it called since the last run."""
        writers[name] = tuple(log)
        log.clear()
        return result

    lake = Lake(spark, LakePaths.from_root(tmp_path_factory.mktemp("incremental")))
    source = silver_scheduling.stream_source(spark)
    e = {name: event_at(H1 + timedelta(minutes=5 * i)) for i, name in enumerate("abc", start=1)}
    e["c"] = event_at(H2 + timedelta(minutes=5))
    e["d"] = event_at(H3 + timedelta(minutes=5))
    e["e"] = event_at(H1 + timedelta(minutes=20))
    bad_enum = example(
        "interview_cancelled",
        event_ts="2025-03-01T11:06:00.000Z",
        sent_ts="2025-03-01T11:06:00.000Z",
        payload__reason="BAD",
    )
    keys = {
        "h1": put_object(lake, H1, [e["a"], e["a"], e["b"], '{"event_id": "trunc']),
        "h2": put_object(lake, H2, [e["c"], e["a"], bad_enum]),
        "h3": put_object(lake, H3, [e["d"]]),
    }
    runs = {
        "r1": track("r1", run(lake, source, "r1", "incremental", H1 + timedelta(hours=1))),
        "r2": track("r2", run(lake, source, "r2", "incremental", H2 + timedelta(hours=1))),
    }
    # An object lands in H1's prefix after r2 listed it, as Firehose can deliver late. Its mtime
    # is when it was written, so it is also the latest copy of anything it repeats.
    keys["late"] = put_object(lake, H1, [e["e"], e["c"]], part=1, arrived=H2 + timedelta(hours=1.5))

    def r3() -> SilverRun:
        return run(lake, source, "r3", "incremental", H3 + timedelta(hours=1), window=24)

    runs["r3"] = track("r3", r3())
    runs["r3-retry"] = track("r3-retry", r3())
    fingerprints = {"before-crash": tables(lake, source)}
    # A crash after the writes but before the commit: no record, no touched file.
    lake.delete_tree(live.record_key(lake, source.name, "r3"))
    lake.delete_tree(lake.paths.state("touched_partitions", "r3"))
    runs["r3-after-crash"] = track("r3-after-crash", r3())
    fingerprints["after-crash"] = tables(lake, source)

    bulk_root = Path(tmp_path_factory.mktemp("bulk"))
    shutil.copytree(Path(lake.paths.root.removeprefix("file:")) / "bronze", bulk_root / "bronze")
    bulk_lake = Lake(spark, LakePaths.from_root(bulk_root))
    runs["b1"] = track("b1", run(bulk_lake, source, "b1", "bulk", H3 + timedelta(hours=1)))
    fingerprints["bulk"] = tables(bulk_lake, source)
    return History(lake, bulk_lake, source, e, keys, runs, fingerprints, writers)


def test_each_run_takes_only_the_objects_it_has_not_seen(history: History) -> None:
    objects = {name: [f.key for f in r.record.objects] for name, r in history.runs.items()}
    k = history.keys
    assert objects["r1"] == [k["h1"]]
    assert objects["r2"] == [k["h2"]]  # h1 is in the window, but already processed
    assert objects["r3"] == sorted([k["late"], k["h3"]])  # the late object, still in the window


def test_counts_reconcile_for_every_run(history: History) -> None:
    for name, result in history.runs.items():
        c = result.record.counts
        assert c["lines"] == c["written"] + c["duplicates"] + sum(c["quarantined"].values()), name
    assert history.runs["r1"].record.counts == {
        "objects": 1,
        "lines": 4,
        "written": 2,
        "duplicates": 1,
        "quarantined": {"MALFORMED_JSON": 1},
    }
    r2 = history.runs["r2"].record.counts
    assert (r2["written"], r2["duplicates"], r2["quarantined"]) == (1, 1, {"INVALID_ENUM": 1})


def test_a_row_already_in_silver_wins_over_a_later_copy(history: History) -> None:
    lake, source = history.lake, history.source
    silver = live.table(lake, source.name, lake.paths.silver(source.table), source.schema)
    rows = {row.event_id: row for row in silver.collect()}
    assert set(rows) == {history.events[n]["event_id"] for n in "abcde"}
    a, c = rows[history.events["a"]["event_id"]], rows[history.events["c"]["event_id"]]
    assert (a._source_file, a._source_line, a._run_id) == (history.keys["h1"], 1, "r1")
    assert (c._source_file, c._run_id) == (history.keys["h2"], "r2")


def test_touched_partitions_cover_the_batch_and_name_the_run(history: History) -> None:
    lake = history.lake
    assert history.runs["r2"].record.touched == (date(2025, 3, 1),)
    assert history.runs["r3"].record.touched == (date(2025, 3, 1), date(2025, 3, 2))
    assert lake.read_json(lake.paths.state("touched_partitions", "r3", "scheduling.json")) == {
        "run_id": "r3",
        "source": "scheduling",
        "table": "silver/scheduling_events",
        "mode": "incremental",
        "event_dates": ["2025-03-01", "2025-03-02"],
    }


def test_a_finished_run_is_not_run_again(history: History) -> None:
    retry = history.runs["r3-retry"]
    assert retry.skipped and retry.record == history.runs["r3"].record


def test_a_run_retried_after_a_crash_adds_nothing_twice(history: History) -> None:
    rerun = history.runs["r3-after-crash"].record
    assert not history.runs["r3-after-crash"].skipped
    assert (rerun.counts["written"], rerun.counts["duplicates"]) == (0, 3)
    assert rerun.touched == history.runs["r3"].record.touched  # gold still hears about them
    assert history.fingerprints["after-crash"] == history.fingerprints["before-crash"]


def test_incremental_runs_equal_one_bulk_run(history: History) -> None:
    # Bulk writes through its own code, so this equality is what keeps the two from drifting.
    assert history.writers["b1"] == ("bulk",)
    incremental = ("r1", "r2", "r3", "r3-after-crash")
    assert {history.writers[name] for name in incremental} == {("incremental",)}
    assert history.writers["r3-retry"] == ()  # it had finished: nothing ran
    assert history.runs["b1"].record.counts["written"] == 5
    assert history.fingerprints["bulk"] == history.fingerprints["after-crash"]


def test_bulk_counts_and_touches_everything_it_wrote(history: History) -> None:
    b1 = history.runs["b1"]
    assert b1.record.counts == {
        "objects": 4,
        "lines": 10,
        "written": 5,
        "duplicates": 3,
        "quarantined": {"INVALID_ENUM": 1, "MALFORMED_JSON": 1},
    }
    assert b1.record.touched == (date(2025, 3, 1), date(2025, 3, 2))
    assert history.bulk_lake.read_json(
        history.bulk_lake.paths.state("touched_partitions", "b1", "scheduling.json")
    )["event_dates"] == ["2025-03-01", "2025-03-02"]


def test_the_merge_gives_the_session_its_settings_back(
    spark: SparkSession, history: History
) -> None:
    # Incremental runs plan without constraint propagation, which ran the planner out of memory
    # on these very batches (ADR-0019, amended 2026-11-30); the session keeps its own setting.
    assert "r1" in history.runs
    assert spark.conf.get("spark.sql.constraintPropagation.enabled") == "true"


# The JSON parse in any spelling a plan may show: the SQL function (`try_parse_json`,
# `parse_json`) or, once optimized, the method it is replaced with (`parseJson`).
PARSE = re.compile(r"(?:try_)?parse_json\(|parseJson\(")


@pytest.mark.parametrize(
    ("module", "folder", "line"),
    [
        (silver_scheduling, "scheduling", event_at(H1)),
        (silver_jobboard, "jobboard", view_at(H1)),
    ],
)
def test_each_line_is_parsed_once(
    spark: SparkSession, tmp_path: Path, module: Any, folder: str, line: dict[str, Any]
) -> None:
    # From files, not an in-memory frame: Spark evaluates projections of in-memory rows while
    # planning, which would leave no parse to count.
    lake = Lake(spark, LakePaths.from_root(tmp_path))
    key = put_object(lake, H1, [line, line, '{"event_id": "trunc'], source=folder)
    built = module.stream_source(spark).build(lake.read_lines([key]), RunContext("p", STARTED), 3)
    with stream_silver._confs(spark, {"spark.sql.debug.maxToStringFields": "100000"}):
        plans = {"rows": optimized_plan(built.rows), "rejected": optimized_plan(built.rejected)}
    # Filters pushed below the classification had the parse substituted into them: the job
    # board's plans held it 134 times, and its full preset took 90 minutes (ADR-0019).
    assert {name: len(PARSE.findall(plan)) for name, plan in plans.items()} == {
        "rows": 1,
        "rejected": 1,
    }


def test_a_refused_setting_leaves_the_others_as_they_were(spark: SparkSession) -> None:
    key = "spark.sql.constraintPropagation.enabled"
    confs = {key: "false", "spark.sql.warehouse.dir": "/elsewhere"}  # static: refused at runtime
    with pytest.raises(Exception, match="CANNOT_MODIFY"), stream_silver._confs(spark, confs):
        pytest.fail("the jobs ran although a setting was refused")
    assert spark.conf.get(key) == "true"


def test_a_setting_that_was_set_comes_back_after_the_merge(spark: SparkSession) -> None:
    key = "spark.sql.constraintPropagation.enabled"
    spark.conf.set(key, "true")
    try:
        with stream_silver._confs(spark, stream_silver.MERGE_CONFS):
            assert spark.conf.get(key) == "false"
        assert spark.conf.get(key) == "true"
    finally:
        spark.conf.unset(key)


def test_each_run_reports_its_dedup_partitions(spark: SparkSession, history: History) -> None:
    cores = spark.sparkContext.defaultParallelism  # these batches are far below 2 MiB
    assert {r.partitions for name, r in history.runs.items() if name != "r3-retry"} == {cores}
    assert history.runs["r3-retry"].partitions is None  # it ran nothing


def test_dedup_partitions_follow_the_batchs_bronze_bytes() -> None:
    def batch(*sizes: int) -> list[FileInfo]:
        return [FileInfo(f"bronze/x/{i}.jsonl.gz", size, 0) for i, size in enumerate(sizes)]

    mib = 1024 * 1024
    assert 2 * mib == stream_silver.BYTES_PER_TASK
    assert dedup_partitions(batch(), cores=10) == 10
    assert dedup_partitions(batch(mib, mib), cores=1) == 1  # exactly 2 MiB
    assert dedup_partitions(batch(mib, mib, 1), cores=1) == 2
    # The seed-1602 batches measured in the ADR-0019 amendment, on 10 cores.
    assert dedup_partitions(batch(112_982_733), cores=10) == 54  # job board, dev
    assert dedup_partitions(batch(1_416_984_611), cores=10) == 676  # job board, full
    assert dedup_partitions(batch(6_965_142), cores=10) == 10  # scheduling, dev
    assert dedup_partitions(batch(66_077_217), cores=10) == 32  # scheduling, full


def test_a_run_without_objects_commits_zeros_and_writes_nothing(
    spark: SparkSession, tmp_path: Path
) -> None:
    lake = Lake(spark, LakePaths.from_root(tmp_path))
    source = silver_scheduling.stream_source(spark)
    modes: tuple[Mode, ...] = ("bulk", "incremental")
    for mode in modes:
        result = run(lake, source, f"empty-{mode}", mode, H1)
        assert result.record.counts == {
            "objects": 0,
            "lines": 0,
            "written": 0,
            "duplicates": 0,
            "quarantined": {},
        }
        assert result.record.touched == ()
    assert not lake.exists(lake.paths.silver(source.table))
    assert not lake.exists(lake.paths.quarantine(source.name))


def test_a_null_partition_holds_lines_without_a_date(history: History) -> None:
    lake, source = history.lake, history.source
    quarantine = lake.paths.quarantine(source.name)
    rejected = live.table(lake, source.name, quarantine, source.quarantine_schema)
    found = {(row.reason_code, row.event_date) for row in rejected.collect()}
    assert found == {("MALFORMED_JSON", None), ("INVALID_ENUM", date(2025, 3, 1))}


def test_bulk_rebuilds_from_what_bronze_holds_now(history: History) -> None:
    lake, source = history.bulk_lake, history.source
    Path(lake.paths.uri(history.keys["h3"]).removeprefix("file:")).unlink()  # regenerated bronze
    rebuilt = run(lake, source, "b2", "bulk", H3 + timedelta(hours=1))
    silver = live.table(lake, source.name, lake.paths.silver(source.table), source.schema)
    assert history.events["d"]["event_id"] not in {row.event_id for row in silver.collect()}
    assert rebuilt.record.counts["written"] == 4
    manifests = versions.Version("b2").key(manifest.manifest_root(lake, source.name))
    assert [r.run_id for r in manifest.records(lake, manifests)] == ["b2"]


def test_the_first_run_and_each_bulk_run_publish_a_version(history: History) -> None:
    runs = history.runs
    # r1 found no version, so it started one; the incremental runs after it write into it.
    assert (runs["r1"].version, runs["r1"].published) == ("r1", True)
    assert {(runs[n].version, runs[n].published) for n in ("r2", "r3", "r3-after-crash")} == {
        ("r1", False)
    }
    assert (runs["b1"].version, runs["b1"].published) == ("b1", True)
    assert history.lake.read_json(versions.pointer_key(history.lake, "scheduling")) == {
        "source": "scheduling",
        "version": "r1",
        "previous": None,
    }


def _scheduling_lake(spark: SparkSession, root: Path) -> tuple[Lake, StreamSource]:
    lake = Lake(spark, LakePaths.from_root(root))
    put_object(lake, H1, [event_at(H1 + timedelta(minutes=5)), '{"event_id": "trunc'])
    return lake, silver_scheduling.stream_source(spark)


def test_a_bulk_run_that_fails_before_publishing_leaves_the_old_version_live(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lake, source = _scheduling_lake(spark, tmp_path)
    run(lake, source, "b1", "bulk", H1 + timedelta(hours=1))
    before = tables(lake, source)
    put_object(lake, H1, [event_at(H1 + timedelta(minutes=9))], part=1)
    with monkeypatch.context() as m:
        m.setattr(versions, "publish", refusing("the publish failed"))
        with pytest.raises(AssertionError, match="the publish failed"):
            run(lake, source, "b2", "bulk", H1 + timedelta(hours=1))
    # b2 wrote a whole version and its record, but readers still get b1, untouched.
    assert versions.live(lake, "scheduling") == versions.Version("b1")
    assert tables(lake, source) == before
    silver = lake.paths.silver(source.table)
    assert lake.children(silver) == ["_v_b1", "_v_b2"]
    # The retry empties its own version, rebuilds it and publishes; b1 stays, as the previous.
    retried = run(lake, source, "b2", "bulk", H1 + timedelta(hours=1))
    assert (retried.published, retried.record.counts["written"]) == (True, 2)
    assert lake.children(silver) == ["_v_b1", "_v_b2"]
    run(lake, source, "b3", "bulk", H1 + timedelta(hours=1))
    for root in stream_silver.roots(lake, source):  # only b3 and the one it replaced remain
        assert lake.children(root) == ["_v_b2", "_v_b3"], root


def test_tables_written_before_versioning_need_a_bulk_run(
    spark: SparkSession, tmp_path: Path
) -> None:
    lake, source = _scheduling_lake(spark, tmp_path)
    old = f"{lake.paths.silver(source.table)}/event_date=2025-03-01/part-0.parquet"
    spark.createDataFrame([], source.schema).write.parquet(lake.paths.uri(old))
    with pytest.raises(versions.UnversionedTablesError, match="rebuild them with --mode bulk"):
        run(lake, source, "r1", "incremental", H1 + timedelta(hours=1))
    assert versions.live(lake, "scheduling") is None
    rebuilt = run(lake, source, "b1", "bulk", H1 + timedelta(hours=1))
    assert rebuilt.published and lake.children(lake.paths.silver(source.table)) == ["_v_b1"]


def test_a_processed_object_that_changes_stops_incremental_runs(
    spark: SparkSession, tmp_path: Path
) -> None:
    lake = Lake(spark, LakePaths.from_root(tmp_path))
    source = silver_scheduling.stream_source(spark)
    put_object(lake, H1, [event_at(H1)])
    run(lake, source, "r1", "incremental", H1 + timedelta(hours=1))
    put_object(lake, H1, [event_at(H1), event_at(H1)])  # rewritten: bronze is append-only
    with pytest.raises(BronzeChangedError, match="rebuild with --mode bulk"):
        run(lake, source, "r2", "incremental", H1 + timedelta(hours=1))


def test_an_unexpected_bronze_key_stops_the_run(spark: SparkSession, tmp_path: Path) -> None:
    lake = Lake(spark, LakePaths.from_root(tmp_path))
    stray = Path(lake.paths.uri("bronze/scheduling/stray.jsonl.gz").removeprefix("file:"))
    stray.parent.mkdir(parents=True)
    stray.write_bytes(b"{}\n")  # an empty file has no split, so Spark never lists it
    with pytest.raises(ValueError, match="unexpected bronze key"):
        run(lake, silver_scheduling.stream_source(spark), "b1", "bulk", H1)


def test_the_job_board_runs_through_the_same_runner(
    spark: SparkSession, tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    lake = Lake(spark, LakePaths.from_root(tmp_path_factory.mktemp("jobboard")))
    source = silver_jobboard.stream_source(spark)
    first, second = view_at(H1 + timedelta(minutes=5)), view_at(H3 + timedelta(minutes=5))
    put_object(lake, H1, [first, first, '{"event_id'], source="jobboard")
    put_object(lake, H3, [second, first], source="jobboard")
    one = run(lake, source, "j1", "incremental", H1 + timedelta(hours=1))
    two = run(lake, source, "j2", "incremental", H3 + timedelta(hours=1), window=24)
    assert (one.record.counts["written"], one.record.counts["duplicates"]) == (1, 1)
    assert (two.record.counts["written"], two.record.counts["duplicates"]) == (1, 1)
    assert lake.read_json(lake.paths.state("touched_partitions", "j2", "jobboard.json")) == {
        "run_id": "j2",
        "source": "jobboard",
        "table": "silver/jobboard_events",
        "mode": "incremental",
        "event_dates": ["2025-03-01", "2025-03-02"],
    }
    bulk = Lake(spark, LakePaths.from_root(tmp_path_factory.mktemp("jobboard-bulk")))
    shutil.copytree(
        Path(lake.paths.root.removeprefix("file:")) / "bronze",
        Path(bulk.paths.root.removeprefix("file:")) / "bronze",
    )
    monkeypatch.setattr(stream_silver, "_merge", refusing("bulk must not merge"))
    run(bulk, source, "jb", "bulk", H3 + timedelta(hours=1))
    assert tables(bulk, source) == tables(lake, source)
