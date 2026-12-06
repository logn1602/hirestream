"""Incident drills (SPEC §19, RUNBOOK "Drills"): an incident the generator injects, run through
the daily chain as `hirestream_daily` runs it, and the outcome SPEC promises.

`late_burst` (T3.5): the scheduling events sent in six hours of one day arrive three days late
(SPEC §6.8, ADR-0012). Two lakes come from the same seed, one with the incident, and both hold
back the days from the burst on (ADR-0052). Each is built in bulk for the day before the burst,
as hirestream_backfill builds it. Then, one day at a time, the live tail lands the day and the
daily chain builds it and loads it into the lake's own warehouse, as hirestream_daily would.

Chaos moves only when an event arrives, never what happens (ADR-0012), so the lake without the
incident is what the other must become once the burst has arrived. Until the arrival day, the
late lake's scheduling silver lacks events sent on the burst day, and only the tables built from
scheduling differ. From the first day both lakes hold the same events, every silver, quarantine
and gold table and every warehouse table must be the same, run stamps aside. A burst event keeps
its usual delivery lag on top of the three days, so that day can come after the arrival day.

The chain's steps run in this process, as in `make equality`, so the runs share one Spark session.
The gates and the metrics views write no table the test compares, so they are left out.
"""

from __future__ import annotations

import math
import os
import subprocess
import sys
import time
from collections.abc import Mapping
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg import sql
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from hirestream import pipeline
from hirestream.cli import app
from hirestream.dq import tables
from hirestream.generator.calendar import resolve_fraction
from hirestream.generator.config import load_config
from hirestream.transforms import gold
from hirestream.transforms.common import lineage
from hirestream.transforms.common.lake import Lake, LakePaths
from hirestream.transforms.fct_application_pipeline import UPDATED_RUN
from tests.cli import cli_runner, plain
from tests.pg import integration, throwaway_db
from tests.pii import TEST_SALT

pytestmark = [pytest.mark.e2e, pytest.mark.drill, integration]
BASE = Path(__file__).parents[2] / "config" / "generator" / "base.yaml"
STORED = ("silver", "quarantine", "gold")
CHAIN = (
    "ingest-ats",
    "ingest-hris",
    *(f"silver-{s}" for s in pipeline.SILVER_SOURCES),
    "gold",
    "load",
)
# Not what a row holds: where and when it was read, and the run that wrote or last changed it.
RUN_SCOPED = (*lineage.LINEAGE_COLUMNS, UPDATED_RUN)
# What a scheduling burst can change before it arrives: scheduling's silver and quarantine, and
# the gold tables built from scheduling silver (ADR-0027, ADR-0028).
SCHEDULING = {
    "silver.scheduling_events",
    "quarantine.scheduling",
    "gold.fct_interview",
    "gold.fct_application_pipeline",
}
LIMIT = 15 * 60  # seconds for a generator command


def hirestream(env: Mapping[str, str], *args: str) -> str:
    """A generator command in a process of its own, as a person runs it."""
    done = subprocess.run(
        [sys.executable, "-m", "hirestream", *args],
        env=dict(env),
        capture_output=True,
        text=True,
        timeout=LIMIT,
        check=False,
    )
    shown = " ".join(args)
    assert done.returncode == 0, (
        f"hirestream {shown}: exit {done.returncode}\n{done.stdout}\n{done.stderr}"
    )
    return done.stdout


def build(env: Mapping[str, str], day: date, mode: pipeline.Mode, run_id: str) -> float:
    """The chain's steps for `day` that write the lake or load the warehouse, each its CLI
    command in this process; seconds."""
    runner = cli_runner()
    started = time.monotonic()
    for step in pipeline.steps(day, mode, run_id):
        if step.name not in CHAIN:
            continue
        result = runner.invoke(app, list(step.args), env=dict(env))
        assert result.exit_code == 0, (
            f"{day} {step.shown()}: exit {result.exit_code}\n{plain(result.output)}\n"
            f"{result.exception!r}"
        )
    return time.monotonic() - started


def lake(spark: SparkSession, root: Path) -> Lake:
    return Lake(spark, LakePaths.from_root(root))


def event_ids(spark: SparkSession, root: Path) -> set[str]:
    events = tables.read(lake(spark, root), "silver.scheduling_events")
    return {row.event_id for row in events.select("event_id").collect()}


def contents(spark: SparkSession, root: Path) -> dict[str, str]:
    """Every live silver, quarantine and gold table's fingerprint, without run-scoped columns."""
    found = lake(spark, root)
    return {
        name: lineage.content_fingerprint(tables.read(found, name), RUN_SCOPED)
        for name in tables.names()
        if name.split(".", 1)[0] in STORED
    }


def warehouse(dsn: str) -> dict[str, tuple[Any, ...] | None]:
    """Every gold table in the warehouse: its rows, and a hash of them without the run stamp."""
    query = (
        "SELECT count(*), md5(coalesce(string_agg(h, '' ORDER BY h), '')) FROM ("
        f"SELECT md5((to_jsonb(t) - '{UPDATED_RUN}')::text) AS h FROM {{}} AS t) AS rows"
    )
    with psycopg.connect(dsn, autocommit=True) as conn:
        return {
            name: conn.execute(sql.SQL(query).format(sql.Identifier("gold", name))).fetchone()
            for name in gold.TABLES
        }


def differing(a: Mapping[str, object], b: Mapping[str, object]) -> set[str]:
    return {name for name in a if a[name] != b[name]}


@pytest.mark.parametrize("preset", ["tiny", pytest.param("dev", marks=pytest.mark.slow)])
def test_a_late_burst_reaches_gold_and_the_warehouse(preset: str, tmp_path: Path) -> None:
    config = load_config(BASE, preset)
    incident = config.incidents.late_burst
    assert incident.source == "scheduling"
    burst = resolve_fraction(config.window, incident.at)  # six of its hours arrive late
    arrival = burst + timedelta(days=incident.delay_days)
    longest_lag = max(band.seconds[1] for band in config.chaos.streams.delivery_lag)
    last = arrival + timedelta(days=math.ceil(longest_lag / 86_400))
    sim_end = config.window.sim_end
    hold_back = (sim_end - burst).days + 1  # land through the day before the burst
    roots = {"late": tmp_path / "late", "on_time": tmp_path / "on_time"}
    flags = {"late": ("--incident", "late_burst"), "on_time": ()}
    missing: dict[date, int] = {}
    took: list[float] = []
    with (
        throwaway_db() as ats_late,
        throwaway_db() as ats_on_time,
        throwaway_db() as wh_late,
        throwaway_db() as wh_on_time,
    ):
        base = {k: v for k, v in os.environ.items() if k != "HIRESTREAM_SLACK_WEBHOOK"}
        base.update(HIRESTREAM_ENV="local", HIRESTREAM_PII_SALT=TEST_SALT)
        dbs = {"late": (ats_late, wh_late), "on_time": (ats_on_time, wh_on_time)}
        envs = {
            name: {
                **base,
                "HIRESTREAM_LAKE_ROOT": str(roots[name]),
                "HIRESTREAM_ATS_DSN": ats,
                "HIRESTREAM_WAREHOUSE_DSN": wh,
            }
            for name, (ats, wh) in dbs.items()
        }
        for name, env in envs.items():
            hirestream(
                env, "generate", "backfill", "--preset", preset,
                "--hold-back-days", str(hold_back), *flags[name],
            )  # fmt: skip
            took.append(build(env, burst - timedelta(days=1), "bulk", "backfill"))
        spark = SparkSession.getActiveSession()
        assert spark is not None  # the CLI's session, which every step joined
        day, before, caught_up = burst, None, None
        while day <= last:
            for env in envs.values():
                if day <= sim_end:  # the window's last day landed what arrives after it
                    hirestream(env, "generate", "live-tail", "--through", f"{day}",
                               "--seconds-per-day", "0")  # fmt: skip
                took.append(build(env, day, "incremental", f"daily-{day:%Y%m%d}"))
            late, on_time = event_ids(spark, roots["late"]), event_ids(spark, roots["on_time"])
            assert late <= on_time, f"{day}: the late lake has events the other doesn't"
            gap = on_time - late
            missing[day] = len(gap)
            print(f"{day}: {len(gap)} events not yet in the late lake", file=sys.stderr, flush=True)
            if day == burst:  # what is missing is the burst: sent on its day, within its hours
                sent = (
                    tables.read(lake(spark, roots["on_time"]), "silver.scheduling_events")
                    .where(F.col("event_id").isin(sorted(gap)))
                    .agg(F.min("sent_ts").alias("first"), F.max("sent_ts").alias("last"))
                    .first()
                )
                assert gap and sent is not None
                assert sent.first.date() == burst == sent.last.date(), sent
                assert sent.last - sent.first < timedelta(hours=incident.hours), sent
            if day == arrival - timedelta(days=1):
                before = (
                    differing(contents(spark, roots["late"]), contents(spark, roots["on_time"])),
                    differing(warehouse(wh_late), warehouse(wh_on_time)),
                )
            if day < arrival:
                assert gap, f"{day}: the burst's events arrived before {arrival}"
            elif not gap:
                caught_up = day
                break
            day += timedelta(days=1)
        assert caught_up is not None, f"the late lake still lacked events on {last}: {missing}"
        lakes = (contents(spark, roots["late"]), contents(spark, roots["on_time"]))
        warehouses = (warehouse(wh_late), warehouse(wh_on_time))
    print(
        f"burst {burst}, arrival {arrival}, caught up {caught_up}; {len(took)} builds in "
        f"{sum(took):.0f} s; missing by day {missing}; differing before the arrival {before}",
        file=sys.stderr,
    )
    assert before is not None
    stale_lake, stale_warehouse = before
    assert "silver.scheduling_events" in stale_lake and stale_lake <= SCHEDULING, stale_lake
    assert stale_warehouse <= {"fct_interview", "fct_application_pipeline"}, stale_warehouse
    assert len(lakes[0]) == len(tables.SILVER) + len(gold.TABLES)
    assert differing(*lakes) == set()
    assert all(found is not None and found[0] > 0 for found in warehouses[0].values()), warehouses
    assert differing(*warehouses) == set()
