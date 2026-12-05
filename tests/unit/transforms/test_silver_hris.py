"""HRIS silver (ADR-0023) on hand-made snapshot files. One module-scoped history drives most
tests: a first run over two dates (one file full of bad rows, one with a renamed and an unknown
column); a correction for the first date plus a new date; a finished run retried; a run replayed
after a crash before its commit; a bulk rebuild of the same bronze in a second lake; and last, a
file changed in place."""

import shutil
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F

from hirestream.generator.hris import COLUMNS as GENERATOR_COLUMNS
from hirestream.transforms import silver_hris
from hirestream.transforms.common.lake import FileInfo, Lake, LakePaths
from hirestream.transforms.common.lineage import RunContext, content_fingerprint
from hirestream.transforms.common.manifest import BronzeChangedError, Mode
from hirestream.transforms.silver_hris import (
    COLUMNS,
    QUARANTINE,
    SCHEMA,
    Header,
    HrisSilverError,
    HrisSilverRun,
    SnapshotFile,
)
from tests.pii import TEST_KEY, expected_email_hash
from tests.unit.transforms import live
from tests.unit.transforms.hris_bronze import csv_line, employee, put_snapshot

D1, D2, D3, D4 = (date(2025, 3, d) for d in (3, 4, 5, 6))
AS_OF = datetime(2025, 3, 8, tzinfo=UTC)
STARTED = datetime(2026, 1, 1, tzinfo=UTC)
RENAMED = (*("mgr_id" if c == "manager_id" else c for c in COLUMNS), "cost_center")


def values(row: dict[str, str]) -> list[str]:
    return [row[c] for c in COLUMNS]


# The first file: (expected reason or None, the row). Lines are numbered from 2 (1 is the header).
E1 = employee(D1, "E1")
E4_A, E4_B = employee(D1, "E4"), employee(D1, "E4", team="Data")
D1_ROWS: list[tuple[str | None, dict[str, str] | str]] = [
    (None, E1),
    (None, E1),  # an identical copy: collapsed into line 2
    (None, employee(D1, "E2", org="Sales, East", last_name='O"Brien', employment_status="leave")),
    (None, employee(D1, "E3", employment_status="terminated", termination_date="2025-03-03")),
    ("CONFLICTING_DUPLICATE", E4_A),
    ("CONFLICTING_DUPLICATE", E4_B),
    ("MALFORMED_ROW", csv_line(values(employee(D1, "E6"))[:15])),  # too few fields
    ("MALFORMED_ROW", csv_line([*values(employee(D1, "E7")), "extra"])),  # too many
    ("MALFORMED_ROW", ",".join(values(employee(D1, "E8", team='"Plat')))),  # an unclosed quote
    ("MISSING_REQUIRED_FIELD", employee(D1, "")),
    ("INVALID_ENUM", employee(D1, "E10", employment_status="retired")),
    ("UNPARSEABLE_TIMESTAMP", employee(D1, "E11", hire_date="2020-02-30")),
    ("SNAPSHOT_DATE_MISMATCH", employee(D1, "E12", snapshot_date="2025-03-02")),
    (None, employee(D1, "E5", work_email="  E5@Halcyon.Example ", manager_id="")),
]
D2_ROWS = [employee(D2, "E1", manager_id="E000009"), employee(D2, "E2")]
D1_FIX = [employee(D1, "E1", team="Data"), employee(D1, "E2"), employee(D1, "E4")]  # rev 2
D3_ROWS = [employee(D3, "E1", team="Data")]
D4_ROWS = [employee(D4, "E1", team="Data")]

Table = dict[tuple[date, str], Row]


@dataclass
class History:
    lake: Lake
    bulk_lake: Lake
    keys: dict[str, str]
    runs: dict[str, HrisSilverRun]
    tables: dict[str, Table]
    quarantine: dict[str, list[Row]]
    fingerprints: dict[str, tuple[str, str]]
    replay_fingerprints: tuple[str, str]
    records: dict[str, dict[str, Any]]
    changed_error: str


def run(lake: Lake, run_id: str, mode: Mode = "incremental") -> HrisSilverRun:
    return silver_hris.run(lake, TEST_KEY, RunContext(run_id, STARTED), mode=mode, as_of=AS_OF)


def frames(lake: Lake) -> tuple[DataFrame, DataFrame]:
    """The live version's table and quarantine (ADR-0024)."""
    silver = live.table(lake, "hris", lake.paths.silver(silver_hris.TABLE), SCHEMA)
    return silver, live.table(lake, "hris", lake.paths.quarantine("hris"), QUARANTINE)


def read(lake: Lake) -> tuple[Table, list[Row]]:
    silver, rejected = frames(lake)
    return {(r.snapshot_date, r.employee_id): r for r in silver.collect()}, rejected.collect()


def fingerprints(lake: Lake) -> tuple[str, str]:
    silver, rejected = frames(lake)
    return content_fingerprint(silver), content_fingerprint(rejected)


@pytest.fixture(scope="module")
def history(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> History:
    root = tmp_path_factory.mktemp("hris")
    lake = Lake(spark, LakePaths.from_root(root / "lake"))
    keys, runs, tables, quarantine, prints, records = {}, {}, {}, {}, {}, {}
    keys["d1"] = put_snapshot(lake, D1, [row for _, row in D1_ROWS])
    keys["d2"] = put_snapshot(lake, D2, list(D2_ROWS), header=RENAMED)
    runs["r1"] = run(lake, "r1")
    tables["r1"], quarantine["r1"] = read(lake)
    records["r1"] = lake.read_json(live.record_key(lake, "hris", "r1"))

    keys["d1_r2"] = put_snapshot(lake, D1, list(D1_FIX), revision=2)
    keys["d3"] = put_snapshot(lake, D3, list(D3_ROWS))
    runs["r2"] = run(lake, "r2")
    tables["r2"], quarantine["r2"] = read(lake)
    prints["r2"] = fingerprints(lake)
    records["r2"] = lake.read_json(live.record_key(lake, "hris", "r2"))
    records["r2-touched"] = lake.read_json(
        lake.paths.state("touched_partitions", "r2", "hris.json")
    )
    runs["r2-again"] = run(lake, "r2")

    keys["d4"] = put_snapshot(lake, D4, list(D4_ROWS))
    runs["r3"] = run(lake, "r3")
    prints["r3"] = fingerprints(lake)
    records["r3"] = lake.read_json(live.record_key(lake, "hris", "r3"))
    # A crash before the commit: the partitions were written, the record wasn't.
    lake.delete_tree(live.record_key(lake, "hris", "r3"))
    lake.delete_tree(lake.paths.state("touched_partitions", "r3"))
    runs["r3-replay"] = run(lake, "r3")
    replay = fingerprints(lake)
    records["r3-replay"] = lake.read_json(live.record_key(lake, "hris", "r3"))
    tables["r3"], quarantine["r3"] = read(lake)

    bulk_lake = Lake(spark, LakePaths.from_root(root / "bulk"))
    shutil.copytree(root / "lake" / "bronze", root / "bulk" / "bronze")
    runs["bulk"] = run(bulk_lake, "b1", mode="bulk")
    prints["bulk"] = fingerprints(bulk_lake)

    path = Path(lake.paths.uri(keys["d3"]).removeprefix("file:"))
    put_snapshot(lake, D3, [employee(D3, "E1", team="Other")])  # the same key, rewritten
    assert path.exists()
    with pytest.raises(BronzeChangedError) as caught:
        run(lake, "r4")
    runs["r5"] = run(lake, "r5", mode="bulk")
    tables["r5"], quarantine["r5"] = read(lake)
    return History(
        lake, bulk_lake, keys, runs, tables, quarantine, prints, replay, records, str(caught.value)
    )


# -- the first run: every rule on one file --------------------------------------------------------


def test_each_bad_row_gets_its_reason(history: History) -> None:
    got = {(q._source_line, q.reason_code) for q in history.quarantine["r1"]}
    expected = {(n, why) for n, (why, _) in enumerate(D1_ROWS, start=2) if why is not None}
    assert got == expected
    assert {q._source_file for q in history.quarantine["r1"]} == {history.keys["d1"]}


def test_quarantine_keeps_no_raw_line_and_names_the_employee(history: History) -> None:
    rows = {q._source_line: q for q in history.quarantine["r1"]}
    assert all(q.raw_line is None for q in rows.values())  # it would hold names and an email
    assert rows[6].employee_id == "E4" and rows[11].employee_id is None
    assert rows[8].reason_detail == "15 fields; the header has 16"
    assert rows[9].reason_detail == "17 fields; the header has 16"
    assert rows[10].reason_detail == "a quote outside a quoted field, or never closed"
    assert rows[12].reason_detail == "employment_status=retired"
    assert rows[13].reason_detail == "not yyyy-MM-dd: hire_date=2020-02-30"
    assert rows[14].reason_detail == "snapshot_date=2025-03-02 in a file filed under 2025-03-03"
    assert (
        rows[6].reason_detail == "copies of this employee differ in this file: 2 rows, 2 versions"
    )
    assert all(q.snapshot_date == D1 and q._run_id == "r1" for q in rows.values())


def test_a_conflicting_duplicate_leaves_the_employee_out_of_that_date(history: History) -> None:
    table = history.tables["r1"]
    assert {e for d, e in table if d == D1} == {"E1", "E2", "E3", "E5"}


def test_an_identical_copy_collapses_into_its_first_line(history: History) -> None:
    assert history.tables["r1"][(D1, "E1")]._source_line == 2
    counts = history.runs["r1"].record.counts
    assert counts["lines"] == len(D1_ROWS) + len(D2_ROWS)
    assert counts["collapsed"] == 1
    assert counts["written"] == 6
    assert counts["quarantined"] == {
        "MISSING_REQUIRED_FIELD": 1, "INVALID_ENUM": 1, "UNPARSEABLE_TIMESTAMP": 1,
        "MALFORMED_ROW": 3, "SNAPSHOT_DATE_MISMATCH": 1, "CONFLICTING_DUPLICATE": 2,
    }  # fmt: skip
    assert counts["lines"] == (
        counts["written"] + counts["collapsed"] + sum(counts["quarantined"].values())
    )


def test_quoted_fields_and_types(history: History) -> None:
    e2 = history.tables["r1"][(D1, "E2")]
    assert e2.org == "Sales, East"
    assert e2.employment_status == "leave"
    e3 = history.tables["r1"][(D1, "E3")]
    assert (e3.termination_date, e3.hire_date) == (D1, date(2020, 1, 6))
    assert e3.job_effective_date == date(2023, 4, 1)
    e5 = history.tables["r1"][(D1, "E5")]
    assert e5.manager_id is None and e5.ats_candidate_id is None  # empty fields are nulls


def test_names_are_dropped_and_the_email_hashed(history: History) -> None:
    assert not {"first_name", "last_name", "work_email"} & set(SCHEMA.fieldNames())
    table = history.tables["r1"]
    assert table[(D1, "E1")].email_hash == expected_email_hash("e1@halcyon.example")
    assert table[(D1, "E5")].email_hash == expected_email_hash("  E5@Halcyon.Example ")


def test_the_renamed_header_maps_back_and_unknown_columns_are_recorded(history: History) -> None:
    table = history.tables["r1"]
    assert table[(D2, "E1")].manager_id == "E000009"
    assert table[(D2, "E2")].manager_id == "E000001"
    record = history.records["r1"]
    assert record["headers"][history.keys["d2"]] == {
        "unknown": ["cost_center"],
        "missing": [],
        "renamed": {"mgr_id": "manager_id"},
    }
    assert record["headers"][history.keys["d1"]] == {"unknown": [], "missing": [], "renamed": {}}


def test_lineage(history: History) -> None:
    row = history.tables["r1"][(D2, "E2")]
    assert (row._source_file, row._source_line) == (history.keys["d2"], 3)
    assert row._arrival_ts == datetime(2025, 3, 5, 2)  # the file's mtime, read back in UTC
    assert (row._run_id, row._ingested_at) == ("r1", datetime(2026, 1, 1))


# -- a correction supersedes ----------------------------------------------------------------------


def test_a_correction_replaces_its_date_entirely(history: History) -> None:
    run2 = history.runs["r2"]
    assert run2.record.touched == (D1, D3)
    assert run2.superseded == (history.keys["d1"],)
    assert {o.key for o in run2.record.objects} == {history.keys["d1_r2"], history.keys["d3"]}
    table = history.tables["r2"]
    assert {e for d, e in table if d == D1} == {"E1", "E2", "E4"}  # E3 and E5 went with r1
    assert table[(D1, "E1")].team == "Data"
    assert table[(D1, "E1")]._source_file == history.keys["d1_r2"]
    assert history.quarantine["r2"] == []  # the replaced file's quarantine went with it
    assert table[(D2, "E1")]._run_id == "r1"  # an untouched date is left alone
    record = history.records["r2"]
    assert record["read"] == [history.keys["d1_r2"], history.keys["d3"]]
    assert record["superseded"] == [history.keys["d1"]]


def test_the_superseded_file_stays_in_bronze(history: History) -> None:
    assert history.lake.exists(history.keys["d1"])


def test_a_finished_run_is_skipped(history: History) -> None:
    again = history.runs["r2-again"]
    assert again.skipped and again.record == history.runs["r2"].record
    assert again.superseded == history.runs["r2"].superseded


def test_a_run_replayed_after_a_crash_changes_nothing(history: History) -> None:
    assert history.replay_fingerprints == history.fingerprints["r3"]
    assert history.records["r3-replay"] == history.records["r3"]
    assert history.runs["r3"].record.touched == (D4,)


def test_incremental_runs_equal_one_bulk_run(history: History) -> None:
    assert history.fingerprints["bulk"] == history.fingerprints["r3"]
    bulk = history.runs["bulk"]
    assert bulk.record.touched == (D1, D2, D3, D4)
    assert bulk.superseded == (history.keys["d1"],)


def test_a_bulk_run_publishes_a_version_beside_the_one_it_replaced(history: History) -> None:
    runs, lake = history.runs, history.lake
    assert (runs["r1"].version, runs["r1"].published) == ("r1", True)  # the first run
    assert (runs["r3"].version, runs["r3"].published) == ("r1", False)
    assert (runs["r5"].version, runs["r5"].published) == ("r5", True)
    for root in silver_hris.roots(lake):  # the table, quarantine and records switch together
        assert lake.children(root) == ["_v_r1", "_v_r5"], root


def test_the_touched_file_names_the_rebuilt_dates(history: History) -> None:
    assert history.records["r2-touched"] == {
        "run_id": "r2",
        "source": "hris",
        "table": "silver/hris_snapshots",
        "mode": "incremental",
        "snapshot_dates": ["2025-03-03", "2025-03-05"],
    }


def test_a_file_changed_in_place_stops_the_run(history: History) -> None:
    assert "changed in place" in history.changed_error and "--mode bulk" in history.changed_error
    assert history.tables["r5"][(D3, "E1")].team == "Other"  # bulk rebuilds from bronze as it is


# -- files and headers ----------------------------------------------------------------------------


def info(key: str) -> FileInfo:
    return FileInfo(key, 1, 0)


@pytest.mark.parametrize(
    ("key", "day", "revision"),
    [
        ("bronze/hris/snapshot_date=2025-03-03/employees_20250303.csv.gz", D1, 1),
        ("bronze/hris/snapshot_date=2025-03-03/employees_20250303_r2.csv.gz", D1, 2),
        ("bronze/hris/snapshot_date=2025-03-03/employees_20250303_r12.csv.gz", D1, 12),
    ],
)
def test_snapshot_file_names(key: str, day: date, revision: int) -> None:
    parsed = SnapshotFile.parse(info(key))
    assert (parsed.day, parsed.revision) == (day, revision)


@pytest.mark.parametrize(
    ("name", "why"),
    [
        ("snapshot_date=2025-03-03/employees_20250304.csv.gz", "isn't its folder's"),
        ("snapshot_date=2025-03-03/employees_20250303_r1.csv.gz", "2 or more"),
        ("snapshot_date=2025-03-03/employees_20250303_r02.csv.gz", "2 or more"),
        ("snapshot_date=2025-03-03/employees_20250303.csv", "unexpected HRIS file"),
        ("snapshot_date=2025-03-03/notes.txt", "unexpected HRIS file"),
    ],
)
def test_unexpected_file_names_stop_the_run(name: str, why: str) -> None:
    with pytest.raises(HrisSilverError, match=why):
        SnapshotFile.parse(info(f"bronze/hris/{name}"))


def test_header_mapping() -> None:
    header = Header.parse(csv_line(list(RENAMED)))
    assert header.columns[COLUMNS.index("manager_id")] == "manager_id"
    assert header.unknown == ("cost_center",) and header.missing == ()
    assert header.problem() is None
    short = Header.parse("snapshot_date,employee_id,employment_status")
    assert set(short.missing) == set(COLUMNS) - {"snapshot_date", "employee_id",
                                                  "employment_status"}  # fmt: skip
    both = Header.parse(csv_line([*COLUMNS, "mgr_id"]))
    assert both.problem() == "the header names manager_id more than once (after the alias map)"


def test_columns_are_the_generators() -> None:
    assert COLUMNS == GENERATOR_COLUMNS


def test_a_latest_revision_without_a_header_stops_until_corrected(lake: Lake) -> None:
    put_snapshot(lake, D1, [], raw_header="")
    with pytest.raises(HrisSilverError, match="it has no header"):
        run(lake, "x1")
    assert not lake.exists(lake.paths.silver(silver_hris.TABLE))
    put_snapshot(lake, D1, [employee(D1, "E1")], revision=2)
    fixed = run(lake, "x2")
    assert fixed.record.counts["written"] == 1 and len(fixed.superseded) == 1


def test_a_header_naming_a_column_twice_stops_the_run(lake: Lake) -> None:
    put_snapshot(lake, D1, [employee(D1, "E1")], header=(*COLUMNS, "mgr_id"))
    with pytest.raises(HrisSilverError, match="manager_id more than once"):
        run(lake, "y1")


def test_a_missing_required_column_quarantines_every_row(lake: Lake) -> None:
    header = tuple(c for c in COLUMNS if c != "employment_status")
    put_snapshot(lake, D1, [employee(D1, "E1"), employee(D1, "E2")], header=header)
    result = run(lake, "z1")
    assert result.record.counts["quarantined"] == {"MISSING_REQUIRED_FIELD": 2}
    _, rejected = read(lake)
    assert {q.reason_detail for q in rejected} == {"missing: employment_status"}


def test_a_run_with_nothing_new_writes_nothing(lake: Lake) -> None:
    put_snapshot(lake, D1, [employee(D1, "E1")])
    run(lake, "n1")
    quiet = run(lake, "n2")
    assert quiet.record.touched == () and quiet.record.objects == ()
    assert quiet.record.counts == {"files": 0, "files_read": 0, "lines": 0, "written": 0,
                                   "collapsed": 0, "quarantined": {}}  # fmt: skip


def test_an_incremental_run_takes_only_the_dates_before_its_as_of(lake: Lake) -> None:
    # A backfilled lake holds every date of its window; the run for D1 must not read D2 (ADR-0049).
    put_snapshot(lake, D1, [employee(D1, "E1")])
    put_snapshot(lake, D2, [employee(D2, "E1", team="Data")])

    def day(run_id: str, as_of: datetime, mode: Mode = "incremental") -> HrisSilverRun:
        return silver_hris.run(lake, TEST_KEY, RunContext(run_id, STARTED), mode=mode, as_of=as_of)

    end_of_d1 = datetime(2025, 3, 4, tzinfo=UTC)  # D2 begins: D1's snapshot has landed
    assert day("t1", end_of_d1 - timedelta(hours=1)).record.touched == ()
    first = day("t2", end_of_d1)
    assert first.record.touched == (D1,) and first.record.counts["files"] == 1
    assert day("t3", end_of_d1 + timedelta(days=1)).record.touched == (D2,)
    assert day("t4", end_of_d1, mode="bulk").record.touched == (D1, D2)  # bulk reads every date


def test_an_unknown_mode_is_refused(lake: Lake) -> None:
    with pytest.raises(ValueError, match="mode must be one of"):
        silver_hris.run(lake, TEST_KEY, RunContext("m", STARTED), mode="full", as_of=AS_OF)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("line", "fields", "well_formed"),
    [
        ("a,b,c", ["a", "b", "c"], True),
        ('a,"x,y",c', ["a", "x,y", "c"], True),
        ('a,"O""Brien",c', ["a", 'O"Brien', "c"], True),
        ('"",b,', [None, "b", None], True),  # empty fields, quoted or not, are nulls
        ("a,,c", ["a", None, "c"], True),
        ("", [None], True),  # one empty field: the header check calls it short
        ('a,"unclosed,c', None, False),
        ('a,b"c,d', None, False),
        ('a,"x"y,c', None, False),  # text after a closing quote
    ],
)
def test_split_fields(spark: SparkSession, line: str, fields: list[str | None] | None,
                      well_formed: bool) -> None:  # fmt: skip
    split, ok = silver_hris.split_fields(F.col("v"))
    got = spark.createDataFrame([(line,)], "v string").select(split, ok).first()
    assert got is not None and got[1] is well_formed
    if fields is not None:
        assert got[0] == fields
