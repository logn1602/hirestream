"""The gold runner and the SCD1 dimensions, on hand-made ATS bronze through ATS silver
(SPEC §10, ADR-0025)."""

from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from pyspark.sql import Column, Row, SparkSession
from pyspark.sql import functions as F

from hirestream.transforms import gold, silver_ats
from hirestream.transforms.common import keys, versions
from hirestream.transforms.common.lake import Lake, LakePaths
from hirestream.transforms.common.lineage import RunContext
from tests.pii import TEST_KEY, expected_email_hash
from tests.unit.transforms.ats_bronze import application, candidate, land, requisition

EXTRACTED = datetime(2025, 3, 2, 6, tzinfo=UTC)  # when the extract ran: days_open ignores it
STARTED = datetime(2026, 1, 1, tzinfo=UTC)
AS_OF = datetime(2025, 3, 2, 7, tzinfo=UTC)
WINDOW = {"sim_start": "2025-01-01", "sim_end": "2025-03-31"}
PII = {"first_name", "last_name", "email", "phone"}
# T2.6's tables: they read ATS silver and the window, never HRIS (test_gold_employee.py).
SCD1_AND_STATIC = ["dim_date", "dim_source_channel", "dim_requisition", "dim_candidate"]

CANDIDATES = [
    candidate("c1", "Ann@X.example", datetime(2025, 2, 1, 9)),
    candidate("c2", "bo@x.example", datetime(2025, 2, 2), internal="E7", city="Austin"),
    candidate("c3", "cy@x.example", datetime(2025, 2, 3)),  # never applied
]
REQUISITIONS = [
    requisition("r1", datetime(2025, 2, 1)),  # open since 2025-01-02
    requisition(
        "r2",
        datetime(2025, 2, 20, 6),  # the newest change in the data
        status="filled",
        opened=datetime(2025, 1, 10),
        closed=datetime(2025, 2, 15, 12),
        recruiter="E200",
    ),
]
APPLICATIONS = [
    application("a1", "c1", datetime(2025, 2, 5), applied=datetime(2025, 2, 4, 23)),
    application("a2", "c1", datetime(2025, 2, 6), applied=datetime(2025, 2, 1, 8)),
    application("a3", "c2", datetime(2025, 2, 7), applied=datetime(2025, 2, 3, 12)),
]


def ats_lake(spark: SparkSession, root: Path, *, manifest: bool = True) -> Lake:
    """A lake with ATS silver built from one full extract, and the generator's window."""
    lake = Lake(spark, LakePaths.from_root(root))
    rows = {"candidates": CANDIDATES, "requisitions": REQUISITIONS, "applications": APPLICATIONS}
    land(lake, EXTRACTED, rows, mode="full")
    silver_ats.run(lake, TEST_KEY, RunContext("s1", STARTED), mode="bulk", as_of=AS_OF)
    if manifest:
        lake.write_new_json("_runs/backfill/manifest.json", {"window": WINDOW})
    return lake


def run(
    lake: Lake, run_id: str, tables: list[str] | None = None, window: gold.Window | None = None
) -> gold.GoldRun:
    context = RunContext(run_id, STARTED)
    return gold.run(lake, context, tables=tables, as_of=AS_OF, reprocess_days=7, window=window)


def read(lake: Lake, table: str) -> list[Row]:
    schema = gold.TABLES[table].schema
    return versions.read_live(lake, gold.pointer(table), lake.paths.gold(table), schema).collect()


def rows_of(lake: Lake, table: str, version: str) -> dict[int, dict[str, object]]:
    """One version of a gold table, by surrogate key."""
    t = gold.TABLES[table]
    df = lake.read_parquet(versions.Version(version).key(lake.paths.gold(table)), t.schema)
    return {r[t.key]: r.asDict() for r in df.collect()}


@pytest.fixture(scope="module")
def built(
    spark: SparkSession, tmp_path_factory: pytest.TempPathFactory
) -> tuple[Lake, gold.GoldRun]:
    lake = ats_lake(spark, tmp_path_factory.mktemp("gold"))
    return lake, run(lake, "g1", tables=SCD1_AND_STATIC)


def test_every_table_publishes_a_version_and_the_run_is_recorded(
    built: tuple[Lake, gold.GoldRun],
) -> None:
    lake, result = built
    assert {n: (t.version, t.published) for n, t in result.tables.items()} == {
        n: ("g1", True) for n in SCD1_AND_STATIC
    }
    assert {n: t.rows for n, t in result.tables.items()} == {
        "dim_date": 30 + 90 + 365 + 1,
        "dim_source_channel": 6,
        "dim_requisition": 3,
        "dim_candidate": 4,
    }
    for name in SCD1_AND_STATIC:
        assert versions.live(lake, gold.pointer(name)) == versions.Version("g1"), name
    record = lake.read_json(gold.record_key(lake, "g1"))
    assert record["inputs"] == {
        "window": WINDOW,
        "ats": {
            "version": "s1",
            "extract": "20250302T060000Z",
            "data_as_of": "2025-02-20T06:00:00Z",
        },
        "hris": None,  # no HRIS table was built
        "scheduling": None,
        "jobboard": None,
    }
    assert (record["mode"], record["reprocess_days"], record["as_of"]) == (
        "incremental",
        7,
        "2025-03-02T07:00:00Z",
    )


def test_requisitions_keep_their_state_and_days_open_runs_to_the_newest_change(
    built: tuple[Lake, gold.GoldRun],
) -> None:
    rows = {r.req_id: r.asDict() for r in read(built[0], "dim_requisition") if r.req_id}
    common = {
        "title": "Engineer",
        "role_family": "engineering",
        "job_level": "L4",
        "org": "Platform",
        "team": "Data",
        "location_city": "Seattle",
        "headcount": 2,
        "is_evergreen": False,
        "is_internal_only": False,
        "hiring_manager_employee_id": "E100",
    }
    for row in rows.values():
        del row["requisition_sk"]
    assert rows == {
        "r1": {  # still open: 49 days and 6 hours to r2's update, not to the extract or today
            **common,
            "req_id": "r1",
            "status": "open",
            "opened_date": date(2025, 1, 2),
            "closed_date": None,
            "recruiter_employee_id": None,
            "days_open": 49.25,
        },
        "r2": {  # filled: 36 days and 12 hours from opened to closed
            **common,
            "req_id": "r2",
            "status": "filled",
            "opened_date": date(2025, 1, 10),
            "closed_date": date(2025, 2, 15),
            "recruiter_employee_id": "E200",
            "days_open": 36.5,
        },
    }


def test_extracting_the_same_data_again_gives_the_same_gold(
    spark: SparkSession, tmp_path: Path
) -> None:
    lake = ats_lake(spark, tmp_path)
    scd1 = ["dim_requisition", "dim_candidate"]
    first = run(lake, "g1", tables=scd1)
    rows = {"candidates": CANDIDATES, "requisitions": REQUISITIONS, "applications": APPLICATIONS}
    later = EXTRACTED + timedelta(days=7)
    land(lake, later, rows, mode="full")  # a new baseline of the same data, a week later
    silver_ats.run(lake, TEST_KEY, RunContext("s2", STARTED), mode="incremental", as_of=later)
    second = run(lake, "g2", tables=scd1)
    for table in scd1:
        assert rows_of(lake, table, "g2") == rows_of(lake, table, "g1"), table
    assert first.record["inputs"]["ats"] == {
        "version": "s1",
        "extract": "20250302T060000Z",
        "data_as_of": "2025-02-20T06:00:00Z",
    }
    assert second.record["inputs"]["ats"] == {
        "version": "s2",
        "extract": "20250309T060000Z",
        "data_as_of": "2025-02-20T06:00:00Z",  # the data's clock didn't move
    }


def test_candidates_carry_their_first_application_and_no_pii(
    built: tuple[Lake, gold.GoldRun],
) -> None:
    assert not PII & set(gold.TABLES["dim_candidate"].schema.fieldNames())
    rows = {r.candidate_id: r for r in read(built[0], "dim_candidate") if r.candidate_id}
    assert {c: r.first_applied_date for c, r in rows.items()} == {
        "c1": date(2025, 2, 1),  # the earlier of its two applications
        "c2": date(2025, 2, 3),
        "c3": None,
    }
    assert {c: r.email_hash for c, r in rows.items()} == {
        "c1": expected_email_hash("Ann@X.example"),
        "c2": expected_email_hash("bo@x.example"),
        "c3": expected_email_hash("cy@x.example"),
    }
    assert (rows["c2"].is_internal, rows["c2"].employee_id, rows["c2"].location_city) == (
        True,
        "E7",
        "Austin",
    )
    assert (rows["c1"].is_internal, rows["c1"].employee_id) == (False, None)


@pytest.mark.parametrize("table", SCD1_AND_STATIC)
def test_surrogate_keys_are_unique_and_only_the_unknown_member_is_minus_one(
    built: tuple[Lake, gold.GoldRun], table: str
) -> None:
    key, natural = gold.TABLES[table].key, gold.TABLES[table].natural
    rows = read(built[0], table)
    assert len({r[key] for r in rows}) == len(rows)
    assert [r[natural] for r in rows if r[key] == keys.UNKNOWN] == [None]  # no real row is -1
    assert [r[key] for r in rows if r[natural] is None] == [keys.UNKNOWN]


@pytest.mark.parametrize("table", ["dim_requisition", "dim_candidate"])
def test_a_surrogate_key_is_the_hash_of_its_natural_key(
    spark: SparkSession, built: tuple[Lake, gold.GoldRun], table: str
) -> None:
    key, natural = gold.TABLES[table].key, gold.TABLES[table].natural
    rows = [r for r in read(built[0], table) if r[natural] is not None]
    ids = spark.createDataFrame([(r[natural],) for r in rows], "id string")
    hashed = {r.id: r.k for r in ids.select("id", F.xxhash64("id").alias("k")).collect()}
    assert {r[natural]: r[key] for r in rows} == hashed


def test_unknown_members_name_nothing_real(built: tuple[Lake, gold.GoldRun]) -> None:
    [req] = [r.asDict() for r in read(built[0], "dim_requisition") if r.requisition_sk == -1]
    assert req == {
        "requisition_sk": -1,
        "req_id": None,
        **dict.fromkeys(
            ("title", "role_family", "job_level", "org", "team", "location_city", "status"),
            "unknown",
        ),
        **dict.fromkeys(
            ("headcount", "is_evergreen", "is_internal_only", "opened_date", "closed_date"), None
        ),
        "hiring_manager_employee_id": None,  # ids stay null: never a join target
        "recruiter_employee_id": None,
        "days_open": None,
    }
    [cand] = [r.asDict() for r in read(built[0], "dim_candidate") if r.candidate_sk == -1]
    assert cand == {
        "candidate_sk": -1,
        "candidate_id": None,
        "is_internal": None,
        "employee_id": None,
        "location_city": "unknown",
        "location_country": "unknown",
        "email_hash": None,
        "first_applied_date": None,
    }


def test_a_finished_run_is_not_run_again(built: tuple[Lake, gold.GoldRun]) -> None:
    lake, first = built
    again = run(lake, "g1")
    assert again.skipped and list(again.tables) == list(first.tables)  # in TABLES' order
    assert {n: (t.version, t.rows, t.published) for n, t in again.tables.items()} == {
        n: (t.version, t.rows, False) for n, t in first.tables.items()
    }


def test_a_run_retried_after_its_publishes_keeps_them(spark: SparkSession, tmp_path: Path) -> None:
    lake = ats_lake(spark, tmp_path)
    run(lake, "g1", tables=["dim_source_channel", "dim_requisition"])
    lake.delete_tree(gold.record_key(lake, "g1"))  # a crash after the publishes, before the record
    retried = run(lake, "g1", tables=["dim_source_channel", "dim_requisition"])
    assert not retried.skipped
    assert {n: (t.version, t.rows, t.published) for n, t in retried.tables.items()} == {
        "dim_source_channel": ("g1", 6, False),
        "dim_requisition": ("g1", 3, False),
    }
    assert lake.exists(gold.record_key(lake, "g1"))


def test_a_later_run_publishes_beside_the_one_it_replaced(
    spark: SparkSession, tmp_path: Path
) -> None:
    lake = ats_lake(spark, tmp_path)
    for run_id in ("g1", "g2", "g3"):
        run(lake, run_id, tables=["dim_candidate"])
    assert lake.children(lake.paths.gold("dim_candidate")) == ["_v_g2", "_v_g3"]


def colliding(*parts: Column) -> Column:
    """A key function under which r2 hashes to the unknown key."""
    return F.when(parts[0] == "r2", F.lit(keys.UNKNOWN).cast("long")).otherwise(F.xxhash64(*parts))


def test_a_real_key_equal_to_the_unknown_key_is_never_published(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lake = ats_lake(spark, tmp_path)
    run(lake, "g1", tables=["dim_requisition"])
    monkeypatch.setattr(keys, "surrogate", colliding)
    with pytest.raises(
        gold.GoldKeyError, match="1 row\\(s\\) with a req_id have requisition_sk -1"
    ):
        run(lake, "g2", tables=["dim_requisition"])
    assert versions.live(lake, gold.pointer("dim_requisition")) == versions.Version("g1")
    assert not lake.exists(gold.record_key(lake, "g2"))


def test_duplicate_surrogate_keys_are_never_published(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lake = ats_lake(spark, tmp_path)
    monkeypatch.setattr(keys, "surrogate", lambda *parts: F.lit(7).cast("long"))
    with pytest.raises(gold.GoldKeyError, match="2 row\\(s\\) share a candidate_sk"):
        run(lake, "g1", tables=["dim_candidate"])  # c1, c2 and c3 all hash to 7: two too many
    assert versions.live(lake, gold.pointer("dim_candidate")) is None


@pytest.mark.parametrize(
    ("rows", "problem"),
    [
        ([(-1, None), (None, "a")], "1 row\\(s\\) have no k$"),
        (
            [(-1, "a"), (5, "b")],
            "1 row\\(s\\) with a n have k -1",
        ),  # no unknown member, so no clash
        ([(-1, None), (5, "a"), (5, "b")], "1 row\\(s\\) share a k with another row"),
        ([(5, "a"), (6, "b")], "found 0 row\\(s\\) with no n, 0 of them keyed -1"),
        ([(-1, None), (5, None)], "found 2 row\\(s\\) with no n, 1 of them keyed -1"),
    ],
)
def test_the_key_guard_names_what_is_wrong(
    spark: SparkSession, rows: list[tuple[int | None, str | None]], problem: str
) -> None:
    df = spark.createDataFrame(rows, "k long, n string")
    with pytest.raises(gold.GoldKeyError, match=problem):
        gold.check_keys(df, "t", "k", "n")
    sound = spark.createDataFrame([(-1, None), (5, "a")], "k long, n string")
    gold.check_keys(sound, "t", "k", "n")


def test_each_table_needs_only_its_own_inputs(spark: SparkSession, tmp_path: Path) -> None:
    lake = Lake(spark, LakePaths.from_root(tmp_path))
    only = run(lake, "g1", tables=["dim_source_channel"])  # no ATS silver, no generator run
    assert only.record["inputs"] == dict.fromkeys(
        ("window", "ats", "hris", "scheduling", "jobboard")
    )
    with pytest.raises(gold.GoldInputError, match="run `hirestream run silver --source ats` first"):
        run(lake, "g2", tables=["dim_requisition"])
    with pytest.raises(
        gold.GoldInputError, match="exactly one generator run in _runs/, found none"
    ):
        run(lake, "g3", tables=["dim_date"])
    lake.write_new_json("_runs/a/manifest.json", {"window": WINDOW})
    lake.write_new_json("_runs/b/manifest.json", {"window": WINDOW})
    with pytest.raises(gold.GoldInputError, match="found a, b"):
        run(lake, "g4", tables=["dim_date"])
    given = gold.Window(date(2025, 1, 1), date(2025, 1, 31))
    dates = run(lake, "g5", tables=["dim_date"], window=given)
    assert dates.tables["dim_date"].rows == 30 + 31 + 365 + 1


def test_an_empty_ats_has_no_time_to_count_days_open_to(
    spark: SparkSession, tmp_path: Path
) -> None:
    lake = Lake(spark, LakePaths.from_root(tmp_path))
    land(lake, EXTRACTED, {}, mode="full")
    silver_ats.run(lake, TEST_KEY, RunContext("s1", STARTED), mode="bulk", as_of=AS_OF)
    with pytest.raises(gold.GoldInputError, match="saw no rows with an updated_at: the ATS is"):
        run(lake, "g1", tables=["dim_requisition"])


def test_arguments_are_checked(built: tuple[Lake, gold.GoldRun]) -> None:
    lake = built[0]
    with pytest.raises(ValueError, match="no such gold table: dim_colour"):
        run(lake, "x", tables=["dim_colour"])
    with pytest.raises(ValueError, match="mode must be one of"):
        gold.run(lake, RunContext("x", STARTED), mode="bulk", as_of=AS_OF, reprocess_days=7)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="reprocess_days must be >= 0"):
        gold.run(lake, RunContext("x", STARTED), as_of=AS_OF, reprocess_days=-1)
