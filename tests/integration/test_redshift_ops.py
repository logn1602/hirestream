"""What Redshift is sent after a load (ADR-0066), run on Postgres beside its Postgres counterpart:
the same summary, counts and views come out of both."""

from __future__ import annotations

import dataclasses
from collections.abc import Iterator
from datetime import UTC, date, datetime
from typing import Any

import psycopg
import pytest

from hirestream.cloud import redshift_ops
from hirestream.transforms import gold
from hirestream.warehouse import load, metrics
from hirestream.warehouse.run_summary import Quarantined, SilverCount, Summary, publish, steps_of
from tests.pg import integration
from tests.redshift import data_api

pytestmark = [pytest.mark.integration, integration]

CHAIN = ["ingest-ats", "upload", "silver-ats", "dq-silver", "gold"]
STATES = {"ingest-ats": "success", "upload": "success", "silver-ats": "failed"}
OPS = ("pipeline_runs", "pipeline_run_steps", "pipeline_run_silver", "pipeline_run_quarantine")
FAILED = Summary(
    "r1",
    date(2025, 3, 31),
    "incremental",
    steps_of(CHAIN, STATES),
    datetime(2025, 4, 1, 0, 0, 0, 123456, tzinfo=UTC),
    datetime(2025, 4, 1, 0, 2, 30, tzinfo=UTC),
    (SilverCount("ats", "ats_offers", 1000, 990, 4, 6),),
    (Quarantined("ats", "ats_offers", "BAD_JSON", 6),),
)


@pytest.fixture
def wh(fresh_db: str, monkeypatch: pytest.MonkeyPatch) -> Iterator[psycopg.Connection[Any]]:
    monkeypatch.setattr(redshift_ops, "apply_ddl", lambda api: None)  # Postgres has its own
    with psycopg.connect(fresh_db, autocommit=True) as conn:
        conn.execute("SET TIME ZONE 'UTC'")
        load.apply_ddl(conn)
        yield conn


def ops(conn: psycopg.Connection[Any]) -> dict[str, list[tuple[Any, ...]]]:
    return {t: sorted(conn.execute(f"SELECT * FROM ops.{t}".encode()).fetchall()) for t in OPS}


def test_both_warehouses_get_the_same_summary(wh: psycopg.Connection[Any]) -> None:
    for attempt, statuses in (("a1", ("fail", "fail")), ("a2", ("fail", "warn", "warn"))):
        for i, status in enumerate(statuses):
            wh.execute(
                "INSERT INTO ops.dq_results (run_id, layer, attempt, check_id, table_name, status,"
                " executed_at) VALUES ('r1', 'silver', %s, %s, 't', %s, now())",
                (attempt, f"C-{i}", status),
            )
    api = data_api(wh)
    sent = redshift_ops.publish_summary(api, FAILED)
    found = ops(wh)
    assert publish(wh, FAILED) == sent and (sent.dq_warnings, sent.dq_failures) == (2, 1)
    assert ops(wh) == found and all(found.values())

    given = {"silver-ats": "success", "dq-silver": "success", "gold": "success"}
    states = redshift_ops.with_earlier_states(api, "r1", CHAIN, given)
    assert states == dict.fromkeys(CHAIN, "success")  # the rest of the run, once it was fixed
    rest = dataclasses.replace(FAILED, steps=steps_of(CHAIN, states), silver=(), quarantine=())
    redshift_ops.publish_summary(api, rest)  # over the first try's rows
    after = ops(wh)
    assert [(r[3], r[4], r[6]) for r in after["pipeline_runs"]] == [("success", None, 5)]
    assert len(after["pipeline_run_steps"]) == 5 and after["pipeline_run_silver"] == []


def test_the_views_and_the_counts(wh: psycopg.Connection[Any]) -> None:
    api = data_api(wh)
    views = redshift_ops.refresh_metrics(api)
    assert redshift_ops.refresh_metrics(api) == views == metrics.refresh(wh)
    counts = redshift_ops.table_counts(api, gold.TABLES)
    assert counts == load.table_counts(wh, gold.TABLES) == dict.fromkeys(gold.TABLES, 0)
