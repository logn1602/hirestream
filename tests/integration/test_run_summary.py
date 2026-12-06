"""A run's summary against a real Postgres (ADR-0048): what `publish` writes, a cleared run
republishing over its rows, the gates' latest attempt counted, the M11 views over it, and `run
summary` from the command line, alerting on a failed run."""

from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import psycopg
import pytest

from hirestream.cli import app
from hirestream.dashboards import questions
from hirestream.warehouse import metrics
from hirestream.warehouse.run_summary import Quarantined, SilverCount, Summary, publish, steps_of
from tests.cli import cli_runner, plain
from tests.pg import integration

pytestmark = [pytest.mark.integration, integration]

CHAIN = ["ingest-ats", "silver-jobboard", "dq-silver", "gold"]
DAY = date(2025, 3, 31)
STARTED = datetime(2025, 4, 1, 0, 0, tzinfo=UTC)
FINISHED = datetime(2025, 4, 1, 0, 2, 30, tzinfo=UTC)


@pytest.fixture
def wh(fresh_db: str) -> Iterator[psycopg.Connection[Any]]:
    with psycopg.connect(fresh_db, autocommit=True) as conn:
        conn.execute("SET TIME ZONE 'UTC'")
        metrics.refresh(conn)  # the DDL, then the views
        yield conn


def rows(conn: psycopg.Connection[Any], query: str) -> list[tuple[Any, ...]]:
    return conn.execute(query.encode()).fetchall()


def failed_run() -> Summary:
    states = {
        "ingest-ats": "success",
        "silver-jobboard": "success",
        "dq-silver": "failed",
        "gold": "upstream_failed",
    }
    return Summary(
        "r1",
        DAY,
        "incremental",
        steps_of(CHAIN, states),
        STARTED,
        FINISHED,
        (SilverCount("jobboard", "jobboard_events", 1000, 990, 4, 6),),
        (
            Quarantined("jobboard", "jobboard_events", "BAD_JSON", 5),
            Quarantined("jobboard", "jobboard_events", "LATE", 1),
        ),
    )


def dq(conn: psycopg.Connection[Any], attempt: str, *statuses: str) -> None:
    for i, status in enumerate(statuses):
        conn.execute(
            "INSERT INTO ops.dq_results (run_id, layer, attempt, check_id, table_name, status,"
            " executed_at) VALUES ('r1', 'silver', %s, %s, 't', %s, %s)",
            (attempt, f"C-{i}", status, FINISHED),
        )


def test_a_failed_run_is_published_with_its_steps_counts_and_gates(
    wh: psycopg.Connection[Any],
) -> None:
    dq(wh, "20250401T000100Z", "fail", "fail", "warn")  # the first attempt
    dq(wh, "20250401T000200Z", "fail", "warn", "pass")  # the retry: the latest
    published = publish(wh, failed_run())
    assert (published.dq_warnings, published.dq_failures) == (1, 1)
    assert rows(wh, "SELECT * FROM ops.pipeline_runs") == [
        ("r1", DAY, "incremental", "failed", "dq-silver", 4, 2, 1, 1, STARTED, FINISHED)
    ]
    assert rows(wh, "SELECT position, step, state FROM ops.pipeline_run_steps ORDER BY 1") == [
        (1, "ingest-ats", "success"),
        (2, "silver-jobboard", "success"),
        (3, "dq-silver", "failed"),
        (4, "gold", "upstream_failed"),
    ]
    assert rows(
        wh,
        "SELECT source, table_name, reason, quarantined, lines, rate"
        " FROM metrics.m11_quarantine_by_reason ORDER BY reason",
    ) == [
        ("jobboard", "jobboard_events", "BAD_JSON", 5, 1000, 0.005),
        ("jobboard", "jobboard_events", "LATE", 1, 1000, 0.001),
    ]
    assert rows(wh, "SELECT status, seconds FROM metrics.m11_pipeline_runs") == [("failed", 150.0)]


def test_a_cleared_run_republishes_over_its_rows(wh: psycopg.Connection[Any]) -> None:
    publish(wh, failed_run())
    states = dict.fromkeys(CHAIN, "success")
    again = Summary("r1", DAY, "incremental", steps_of(CHAIN, states), STARTED, FINISHED)
    publish(wh, again)
    assert rows(wh, "SELECT status, failed_step, steps_succeeded FROM ops.pipeline_runs") == [
        ("success", None, 4)
    ]
    assert rows(wh, "SELECT count(*) FROM ops.pipeline_run_steps") == [(4,)]
    assert rows(wh, "SELECT count(*) FROM ops.pipeline_run_quarantine") == [(0,)]


def test_pipeline_healths_run_cards_read_the_summaries(wh: psycopg.Connection[Any]) -> None:
    publish(wh, failed_run())
    cards = questions.HEALTH_CARDS
    runs = rows(wh, cards["runs"].sql)
    assert [(r[0], r[1], r[3], r[4]) for r in runs] == [(DAY, "r1", "failed", "dq-silver")]
    reasons = rows(wh, cards["quarantine"].sql)
    assert [(r[0], r[3], r[4]) for r in reasons] == [(DAY, "BAD_JSON", 5), (DAY, "LATE", 1)]


def test_run_summary_publishes_from_the_lake_and_alerts_on_a_failed_run(
    tmp_path: Path, fresh_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "state" / "bronze_manifest" / "hris" / "_v_v1"
    folder.mkdir(parents=True)
    counts = {"lines": 30, "written": 27, "collapsed": 1, "quarantined": {"CONFLICTING": 2}}
    (folder / "d1.json").write_text(json.dumps({"run_id": "d1", "counts": counts}))
    (tmp_path / "state" / "current").mkdir(parents=True)
    (tmp_path / "state" / "current" / "hris.json").write_text(json.dumps({"version": "v1"}))
    (tmp_path / "_runs" / "g1").mkdir(parents=True)  # the run register's (ADR-0054)
    (tmp_path / "_runs" / "g1" / "manifest.json").write_text("{}")
    monkeypatch.setenv("HIRESTREAM_LAKE_ROOT", str(tmp_path))
    monkeypatch.setenv("HIRESTREAM_WAREHOUSE_DSN", fresh_db)
    monkeypatch.delenv("HIRESTREAM_SLACK_WEBHOOK", raising=False)
    states = {"ingest-ats": "success", "ingest-hris": "failed", "silver-hris": "upstream_failed"}
    args = ["run", "summary", "--date", "2025-03-31", "--run-id", "d1"]
    result = cli_runner().invoke(
        app, [*args, "--states", json.dumps(states), "--started-at", "2025-04-01T00:00:00Z"]
    )
    assert result.exit_code == 0, result.output
    out = plain(result.output)
    assert "status=failed failed_step=ingest-hris" in out
    assert "silver hris_snapshots: 30 lines, 27 written, 1 duplicates, 2 quarantined" in out
    assert "RUN FAILED d1 for 2025-03-31 (incremental): ingest-hris failed; not run:" in out
    with psycopg.connect(fresh_db) as conn:
        assert rows(conn, "SELECT status, steps, steps_succeeded FROM ops.pipeline_runs") == [
            ("failed", 12, 1)
        ]
        assert rows(conn, "SELECT reason, quarantined FROM ops.pipeline_run_quarantine") == [
            ("CONFLICTING", 2)
        ]
