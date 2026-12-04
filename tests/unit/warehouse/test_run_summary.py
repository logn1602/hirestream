"""A run's summary without a warehouse (ADR-0048): each step's state, how the run ended, its
silver runs' counts from their records, and the alert of a failed run. The publish itself runs
against Postgres in tests/integration/test_run_summary.py."""

import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pytest

from hirestream import alerts
from hirestream.transforms.common.lake import LakePaths
from hirestream.warehouse.gold_files import LocalLake
from hirestream.warehouse.run_summary import (
    NOT_RUN,
    Published,
    Quarantined,
    RunAlert,
    SilverCount,
    Summary,
    SummaryError,
    silver_counts,
    steps_of,
)

CHAIN = ["ingest-ats", "ingest-hris", "silver-hris", "dq-silver", "gold"]
DAY = date(2025, 3, 31)
AT = datetime(2025, 4, 1, 1, tzinfo=UTC)


def summary(**states: str) -> Summary:
    given = {k.replace("_", "-"): v for k, v in states.items()}
    return Summary("r1", DAY, "incremental", steps_of(CHAIN, given), None, AT)


def test_every_step_of_the_chain_gets_a_state_in_its_order() -> None:
    steps = steps_of(CHAIN, {"gold": "success", "ingest-ats": "success", "dq-silver": None})
    assert steps == (
        ("ingest-ats", "success"),
        ("ingest-hris", NOT_RUN),
        ("silver-hris", NOT_RUN),
        ("dq-silver", NOT_RUN),
        ("gold", "success"),
    )
    with pytest.raises(SummaryError, match="no step gold-facts in the run's chain"):
        steps_of(CHAIN, {"gold-facts": "success"})


def test_a_run_succeeds_only_when_every_step_did() -> None:
    done = summary(
        **dict.fromkeys(
            ["ingest_ats", "ingest_hris", "silver_hris", "dq_silver", "gold"], "success"
        )
    )
    assert (done.status, done.failed_step, done.not_run, done.succeeded) == ("success", None, (), 5)


def test_a_failed_run_names_the_step_that_failed_and_what_didnt_run() -> None:
    s = summary(
        ingest_ats="success",
        ingest_hris="success",
        silver_hris="failed",
        dq_silver="upstream_failed",
        gold="upstream_failed",
    )
    assert (s.status, s.failed_step, s.not_run, s.succeeded) == (
        "failed",
        "silver-hris",
        ("dq-silver", "gold"),
        2,
    )


def test_a_run_stopped_from_outside_names_its_first_unfinished_step() -> None:
    s = summary(ingest_ats="success", ingest_hris="skipped")
    assert (s.status, s.failed_step) == ("failed", "ingest-hris")
    assert s.not_run == ("silver-hris", "dq-silver", "gold")  # no state: never ran


def test_a_failed_run_alerts_once_with_its_runbook_section() -> None:
    s = summary(
        ingest_ats="success",
        ingest_hris="success",
        silver_hris="success",
        dq_silver="failed",
        gold="upstream_failed",
    )
    text = RunAlert(Published(s, dq_warnings=1, dq_failures=2)).text()
    assert text == (
        "RUN FAILED r1 for 2025-03-31 (incremental): dq-silver failed; not run: gold; "
        "2 DQ failures · docs/RUNBOOK.md#a-failed-run"
    )
    lines: list[str] = []
    assert alerts.send([RunAlert(Published(s, 0, 0))], [alerts.ConsoleSink(lines.append)]) == []
    assert lines == [text.replace("; 2 DQ failures", "")]


def put_record(root: Path, source: str, version: str, record: dict[str, Any]) -> None:
    """A silver run's record in `version` of the source, made live."""
    folder = root / "state" / "bronze_manifest" / source / f"_v_{version}"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / f"{record['run_id']}.json").write_text(json.dumps(record))
    pointer = root / "state" / "current" / f"{source}.json"
    pointer.parent.mkdir(parents=True, exist_ok=True)
    pointer.write_text(json.dumps({"version": version}))


def test_the_silver_counts_come_from_the_runs_records_in_the_live_versions(
    tmp_path: Path,
) -> None:
    stream = {
        "lines": 1000,
        "written": 990,
        "duplicates": 4,
        "quarantined": {"BAD_JSON": 5, "LATE": 1, "NONE": 0},
    }
    put_record(tmp_path, "jobboard", "v1", {"run_id": "r1", "counts": stream})
    hris = {"lines": 30, "written": 29, "collapsed": 1, "quarantined": {}}
    put_record(tmp_path, "hris", "v2", {"run_id": "r1", "counts": hris})
    ats = {"ats_applications": {"read": 12, "written": 10, "superseded": 2}}
    put_record(tmp_path, "ats", "v3", {"run_id": "r1", "counts": ats})
    put_record(tmp_path, "scheduling", "v4", {"run_id": "r0", "counts": stream})  # another run
    lake = LocalLake.at(LakePaths.from_root(tmp_path))
    counts, reasons = silver_counts(lake, "r1")
    assert counts == (
        SilverCount("jobboard", "jobboard_events", 1000, 990, 4, 6),
        SilverCount("ats", "ats_applications", 12, 10, 2, 0),
        SilverCount("hris", "hris_snapshots", 30, 29, 1, 0),
    )
    assert reasons == (
        Quarantined("jobboard", "jobboard_events", "BAD_JSON", 5),
        Quarantined("jobboard", "jobboard_events", "LATE", 1),
    )
    assert silver_counts(lake, "r9") == ((), ())


def test_a_record_outside_the_live_version_isnt_the_runs(tmp_path: Path) -> None:
    put_record(
        tmp_path,
        "hris",
        "old",
        {"run_id": "r1", "counts": {"lines": 1, "written": 1, "collapsed": 0, "quarantined": {}}},
    )
    (tmp_path / "state" / "current" / "hris.json").write_text(json.dumps({"version": "new"}))
    assert silver_counts(LocalLake.at(LakePaths.from_root(tmp_path)), "r1") == ((), ())
