"""The tables made from run records (ADR-0031): what each run recorded, beside what is there."""

from datetime import UTC, date, datetime
from typing import Any

from hirestream.dq import records, tables
from hirestream.transforms.common.lake import Lake
from tests.unit.dq.live import extract, publish, run_record

AS_OF = datetime(2025, 3, 11, tzinfo=UTC)
HEADER = "bronze/hris/snapshot_date=2025-03-10/employees_20250310.csv.gz"


def stream_counts(lines: int, written: int, duplicates: int, quarantined: int) -> dict[str, Any]:
    held = {"MALFORMED_JSON": quarantined} if quarantined else {}
    return {
        "objects": 1,
        "lines": lines,
        "written": written,
        "duplicates": duplicates,
        "quarantined": held,
    }


def test_what_firehose_couldnt_deliver_is_listed_by_source(lake: Lake) -> None:
    assert tables.is_live(lake, "state.firehose_errors")
    assert rows(lake, "state.firehose_errors") == []  # a local lake has no such folder
    key = "bronze/_firehose_errors/jobboard/processing-failed/yyyy=2026/mm=12/dd=27/hh=15/x"
    lake.write_new_text(key, "{}\n")
    assert rows(lake, "state.firehose_errors") == [{"source": "jobboard", "key": key, "bytes": 3}]


def rows(lake: Lake, name: str) -> list[dict[str, Any]]:
    return sorted((r.asDict() for r in tables.read(lake, name).collect()), key=repr)


def test_a_stream_run_sits_beside_the_rows_it_left(lake: Lake) -> None:
    events = [
        {"event_id": f"e{n}", "_run_id": run} for n, run in enumerate(("r1", "r1", "r1", "r2"))
    ]
    held = [{"reason_code": "MALFORMED_JSON", "_run_id": "r1"}]
    publish(lake, {"silver.jobboard_events": events, "quarantine.jobboard": held})
    run_record(
        lake, "jobboard", "r1", stream_counts(lines=6, written=3, duplicates=2, quarantined=1)
    )
    run_record(
        lake, "jobboard", "r2", stream_counts(lines=1, written=1, duplicates=0, quarantined=0)
    )
    found = {r["run_id"]: r for r in rows(lake, "state.silver_runs")}
    assert found["r1"] == {
        "source": "jobboard",
        "run_id": "r1",
        "mode": "incremental",
        "as_of": datetime(2025, 3, 11),  # naive UTC, as Spark collects it
        "table": "jobboard_events",
        "lines": 6,
        "written": 3,
        "duplicates": 2,
        "quarantined": 1,
        "found_written": 3,
        "found_quarantined": 1,
        "landed": None,
    }
    assert (found["r2"]["found_written"], found["r2"]["found_quarantined"]) == (1, 0)


def test_an_hris_run_counts_collapsed_copies_as_its_duplicates(lake: Lake) -> None:
    snapshots = [{"employee_id": e, "_run_id": "h1"} for e in ("E1", "E2")]
    publish(lake, {"silver.hris_snapshots": snapshots, "quarantine.hris": [{"_run_id": "h1"}]})
    counts = {"files": 1, "files_read": 1, "lines": 4, "written": 2, "collapsed": 1}
    run_record(lake, "hris", "h1", {**counts, "quarantined": {"MALFORMED_ROW": 1}}, headers={})
    (found,) = rows(lake, "state.silver_runs")
    assert (found["lines"], found["written"], found["duplicates"], found["quarantined"]) == (
        4,
        2,
        1,
        1,
    )
    assert (found["found_written"], found["found_quarantined"], found["table"]) == (
        2,
        1,
        "hris_snapshots",
    )


def test_an_ats_run_is_set_beside_what_its_extracts_landed(lake: Lake) -> None:
    candidates = [{"candidate_id": c, "_run_id": "a1"} for c in ("c1", "c2")]
    publish(lake, {"silver.ats_candidates": candidates, "silver.ats_offers": []})
    first = extract(
        lake,
        datetime(2025, 3, 1, tzinfo=UTC),
        "full",
        {"candidates": (2, datetime(2025, 3, 1, tzinfo=UTC)), "offers": (0, None)},
    )
    second = extract(
        lake,
        datetime(2025, 3, 2, tzinfo=UTC),
        "incremental",
        {"candidates": (1, datetime(2025, 3, 2, tzinfo=UTC)), "offers": (0, None)},
    )
    counts = {
        "ats_candidates": {"read": 3, "written": 2, "superseded": 1},
        "ats_offers": {"read": 0, "written": 0, "superseded": 0},
    }
    run_record(lake, "ats", "a1", counts, extracts=[first, second])
    run_record(lake, "ats", "a2", {}, extracts=[first, second])  # rebuilt nothing: no rows
    run_record(
        lake,
        "ats",
        "a3",
        {"ats_offers": counts["ats_offers"]},
        extracts=["20250301T000000Z", "gone"],
    )
    found = {(r["run_id"], r["table"]): r for r in rows(lake, "state.silver_runs")}
    assert set(found) == {("a1", "ats_candidates"), ("a1", "ats_offers"), ("a3", "ats_offers")}
    a1 = found["a1", "ats_candidates"]
    assert (a1["lines"], a1["written"], a1["duplicates"], a1["found_written"], a1["landed"]) == (
        3,
        2,
        1,
        2,
        3,
    )
    assert found["a3", "ats_offers"]["landed"] is None  # an extract it names isn't recorded


def test_a_source_without_a_live_version_has_no_runs(lake: Lake) -> None:
    assert rows(lake, "state.silver_runs") == [] and rows(lake, "state.hris_headers") == []
    assert tables.is_live(lake, "state.silver_runs")  # a table of records always exists


def test_hris_headers_name_each_files_changes(lake: Lake) -> None:
    publish(lake, {"silver.hris_snapshots": []})
    header = {"missing": ["team"], "unknown": ["shoe_size"], "renamed": {"mgr_id": "manager_id"}}
    counts = {
        "files": 1,
        "files_read": 1,
        "lines": 0,
        "written": 0,
        "collapsed": 0,
        "quarantined": {},
    }
    run_record(lake, "hris", "h1", counts, headers={HEADER: header})
    assert rows(lake, "state.hris_headers") == [
        {
            "run_id": "h1",
            "file": HEADER,
            "snapshot_date": date(2025, 3, 10),
            "missing": ["team"],
            "unknown": ["shoe_size"],
            "renamed": {"mgr_id": "manager_id"},
        }
    ]


def test_ats_extracts_keep_each_watermark_in_its_type(lake: Lake) -> None:
    at = datetime(2025, 3, 1, 6, tzinfo=UTC)
    extract(
        lake,
        at,
        "full",
        {
            "applications": (5, datetime(2025, 3, 1, 5, 59, tzinfo=UTC)),
            "application_stage_changes": (9, 120),
        },
    )
    found = {r["table"]: r for r in rows(lake, "state.ats_extracts")}
    assert found["applications"]["watermark_ts"] == datetime(2025, 3, 1, 5, 59)
    assert found["applications"]["watermark_id"] is None
    changes = found["application_stage_changes"]
    assert (changes["watermark_ts"], changes["watermark_id"], changes["rows"]) == (None, 120, 9)
    assert (changes["extract_id"], changes["mode"], changes["run_id"]) == (
        "20250301T060000Z",
        "full",
        "x-20250301T060000Z",
    )
    assert records.VIEWS["state.ats_extracts"][1] == tables.schema("state.ats_extracts")
