"""Incident drills (SPEC §19, RUNBOOK "Drills"): an incident the generator injects, run through
the daily chain as `hirestream_daily` runs it, and the outcome SPEC promises.

Each drill compares two lakes from the same seed, one with the incident. An incident moves only
when an event arrives or what a file holds, never what happens (ADR-0012, ADR-0005), so the lake
without it is what the other must become once the incident is over. Both hold back the days from
the incident on (ADR-0052) and are built in bulk for the day before it, as hirestream_backfill
builds a lake. Then, one day at a time, the live tail lands the day in each, and the daily chain
builds it and loads it into the lake's own warehouse, as hirestream_daily would. The chain's
steps run in this process, as in `make equality`, so the runs share one Spark session. That
session outlives a drill, so `make drills` runs each drill in a pytest process of its own: at
dev, the second drill in the first one's JVM ran out of the default heap (T3.10b).

- `late_burst` (T3.5): the scheduling events sent in six hours of one day arrive three days late
  (SPEC §6.8). Until the arrival day, the late lake's scheduling silver lacks events sent on the
  burst day, and only the tables built from scheduling differ. From the first day both lakes hold
  the same events, every silver, quarantine and gold table and every warehouse table must be the
  same, run stamps aside. A burst event keeps its usual delivery lag on top of the three days, so
  that day can come after the arrival day. The silver gate runs each day, and S-SCH-06 must warn
  on the arrival day in the late lake and on no day in the other (T3.9, ADR-0056). The other
  gates and the metrics views write no table this drill compares, so it leaves them out.
- `hris_partial_file` (T3.6): one day's HRIS export holds only its first 60% of rows (ADR-0005).
  The silver gate's S-HR-02 and S-HR-04 must stop that day's run before gold, so nothing is
  published: gold and the warehouse keep the day before (SPEC §12.1). The next day's run stops
  too, as it is compared with the partial day. A corrected revision then lands, the full file as
  `employees_YYYYMMDD_r2.csv.gz` (ADR-0023). Clearing the latest run doesn't read it, since its
  silver sources find the run finished and skip (ADR-0024). A run under a run id of its own
  does, and publishes what the failed runs held back: from then on, every table matches the
  lake without the incident.
"""

from __future__ import annotations

import json
import math
import os
import shutil
import subprocess
import sys
import time
from collections.abc import Collection, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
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
from hirestream.dq.runner import RUNS as DQ_RUNS
from hirestream.generator.calendar import resolve_fraction
from hirestream.generator.config import load_config
from hirestream.generator.hris import snapshot_path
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
# The chain's steps that write the lake or load the warehouse: the gates and the metrics views
# write no table a drill compares.
CHAIN = (
    "ingest-ats",
    "ingest-hris",
    *(f"silver-{s}" for s in pipeline.SILVER_SOURCES),
    "gold",
    "load",
)
GATED = (*CHAIN, "dq-silver")  # the silver gate too, between silver and gold
LATE_BURST = "S-SCH-06 silver.scheduling_events"  # its key in a Gate's alerts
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


@dataclass(frozen=True)
class Outcome:
    """A day's chain: each step's state, as Airflow names them, and what each step that ran
    printed."""

    day: date
    states: dict[str, str]
    printed: dict[str, str]
    seconds: float

    @property
    def failed(self) -> str | None:
        return next((name for name, state in self.states.items() if state == "failed"), None)

    def last(self) -> str:
        """What the last step that ran printed: the failed step, if one failed."""
        return f"{self.day}: {list(self.printed.values())[-1]}"

    def ok(self) -> Outcome:
        """This outcome, once every step has succeeded."""
        assert self.failed is None, self.last()
        return self


def chain(
    env: Mapping[str, str],
    day: date,
    mode: pipeline.Mode,
    run_id: str,
    *,
    only: Collection[str] | None = None,
) -> Outcome:
    """The chain for `day` as `run pipeline` runs it, each step its CLI command in this process,
    until one fails; then the run's summary, as the DAG's teardown publishes it. `only` runs just
    those steps, without the summary."""
    cli = cli_runner()
    started_at, started = datetime.now(UTC), time.monotonic()
    steps = [s for s in pipeline.steps(day, mode, run_id) if only is None or s.name in only]
    states = dict.fromkeys((s.name for s in steps), "upstream_failed")
    printed = {}
    for step in steps:
        result = cli.invoke(app, list(step.args), env=dict(env))
        thrown = "" if isinstance(result.exception, SystemExit | None) else repr(result.exception)
        printed[step.name] = f"{step.shown()}: exit {result.exit_code}\n{result.output}{thrown}"
        states[step.name] = "success" if result.exit_code == 0 else "failed"
        if result.exit_code != 0:
            break
    if only is None:
        summary = pipeline.summary(day, mode, run_id, states, started_at)
        result = cli.invoke(app, list(summary.args), env=dict(env))
        assert result.exit_code == 0, f"{day} summary:\n{plain(result.output)}"
    return Outcome(day, states, printed, time.monotonic() - started)


@dataclass(frozen=True)
class Side:
    """One lake of a drill, with an ats-db and a warehouse of its own."""

    root: Path
    env: dict[str, str]
    warehouse_dsn: str

    def tail(self, day: date) -> None:
        """Land the lake's held-back days through `day`, as hirestream_live_tail does."""
        hirestream(self.env, "generate", "live-tail", "--through", f"{day}",
                   "--seconds-per-day", "0")  # fmt: skip

    def run(
        self,
        day: date,
        mode: pipeline.Mode = "incremental",
        run_id: str | None = None,
        *,
        only: Collection[str] | None = None,
    ) -> Outcome:
        """`day`'s chain; by default as hirestream_daily runs it, under a run id of the day."""
        return chain(self.env, day, mode, run_id or f"daily-{day:%Y%m%d}", only=only)


@contextmanager
def two_lakes(tmp_path: Path, preset: str, incident: str, hold_back: int) -> Iterator[list[Side]]:
    """The lake with `incident` and the same seed's lake without it, in that order, each landed
    through `hold_back` days before `sim_end` (ADR-0052)."""
    with (
        throwaway_db() as ats_incident,
        throwaway_db() as ats_clean,
        throwaway_db() as wh_incident,
        throwaway_db() as wh_clean,
    ):
        base = {k: v for k, v in os.environ.items() if k != "HIRESTREAM_SLACK_WEBHOOK"}
        base.update(HIRESTREAM_ENV="local", HIRESTREAM_PII_SALT=TEST_SALT)
        sides = []
        for name, ats, wh, flags in (
            ("incident", ats_incident, wh_incident, ("--incident", incident)),
            ("clean", ats_clean, wh_clean, ()),
        ):
            root = tmp_path / name
            env = {
                **base,
                "HIRESTREAM_LAKE_ROOT": str(root),
                "HIRESTREAM_ATS_DSN": ats,
                "HIRESTREAM_WAREHOUSE_DSN": wh,
            }
            hirestream(
                env, "generate", "backfill", "--preset", preset,
                "--hold-back-days", str(hold_back), *flags,
            )  # fmt: skip
            sides.append(Side(root, env, wh))
        yield sides


def session() -> SparkSession:
    spark = SparkSession.getActiveSession()
    assert spark is not None  # the CLI's session, which every step joined
    return spark


def lake(spark: SparkSession, root: Path) -> Lake:
    return Lake(spark, LakePaths.from_root(root))


def event_ids(spark: SparkSession, root: Path) -> set[str]:
    events = tables.read(lake(spark, root), "silver.scheduling_events")
    return {row.event_id for row in events.select("event_id").collect()}


def contents(spark: SparkSession, root: Path, layers: Collection[str] = STORED) -> dict[str, str]:
    """Every live table's fingerprint in `layers`, without run-scoped columns."""
    found = lake(spark, root)
    return {
        name: lineage.content_fingerprint(tables.read(found, name), RUN_SCOPED)
        for name in tables.names()
        if name.split(".", 1)[0] in layers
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


def published(spark: SparkSession, side: Side) -> tuple[dict[str, str], dict[str, Any]]:
    """What the lake's consumers read: its live gold tables and its warehouse's."""
    return contents(spark, side.root, ("gold",)), warehouse(side.warehouse_dsn)


def differing(a: Mapping[str, object], b: Mapping[str, object]) -> set[str]:
    return {name for name in a if a[name] != b[name]}


@dataclass(frozen=True)
class Gate:
    """The latest attempt of a run's silver gate."""

    blocking: tuple[str, ...]  # the blocking checks that failed
    alerts: dict[str, tuple[Any, ...]]  # each check that didn't pass: status, observed, threshold


def gate(spark: SparkSession, root: Path, run_id: str) -> Gate:
    attempts = sorted((root / "state" / DQ_RUNS / run_id / "silver").glob("*.json"))
    record = json.loads(attempts[-1].read_text(encoding="utf-8"))
    results = (
        spark.read.parquet(f"{root}/{record['results']}")
        .where(F.col("status") != "pass")
        .select("check_id", "table", "status", "observed_value", "threshold")
        .collect()
    )
    return Gate(
        tuple(sorted(f["check_id"] for f in record["blocking_failures"])),
        {f"{r.check_id} {r.table}": (r.status, r.observed_value, r.threshold) for r in results},
    )


def snapshot_rows(spark: SparkSession, root: Path, day: date) -> int:
    snapshots = tables.read(lake(spark, root), "silver.hris_snapshots")
    return snapshots.where(F.col("snapshot_date") == F.lit(day)).count()


def run_status(dsn: str, run_id: str) -> tuple[Any, ...] | None:
    """The run's status and first failed step, as its summary published them."""
    query = "SELECT status, failed_step FROM ops.pipeline_runs WHERE run_id = %s"
    with psycopg.connect(dsn, autocommit=True) as conn:
        return conn.execute(query, (run_id,)).fetchone()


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
    missing: dict[date, int] = {}
    took: list[float] = []
    warned: dict[str, dict[date, tuple[Any, ...]]] = {"late": {}, "on time": {}}
    with two_lakes(tmp_path, preset, "late_burst", hold_back) as (late, on_time):
        for side in (late, on_time):
            built = side.run(burst - timedelta(days=1), "bulk", "backfill", only=CHAIN)
            took.append(built.ok().seconds)
        spark = session()
        day, before, caught_up = burst, None, None
        while day <= last:
            for side, name in ((late, "late"), (on_time, "on time")):
                if day <= sim_end:  # the window's last day landed what arrives after it
                    side.tail(day)
                took.append(side.run(day, only=GATED).ok().seconds)
                found = gate(spark, side.root, f"daily-{day:%Y%m%d}").alerts.get(LATE_BURST)
                if found is not None:
                    warned[name][day] = found
            in_late, in_on_time = event_ids(spark, late.root), event_ids(spark, on_time.root)
            assert in_late <= in_on_time, f"{day}: the late lake has events the other doesn't"
            gap = in_on_time - in_late
            missing[day] = len(gap)
            print(f"{day}: {len(gap)} events not yet in the late lake", file=sys.stderr, flush=True)
            if day == burst:  # what is missing is the burst: sent on its day, within its hours
                sent = (
                    tables.read(lake(spark, on_time.root), "silver.scheduling_events")
                    .where(F.col("event_id").isin(sorted(gap)))
                    .agg(F.min("sent_ts").alias("first"), F.max("sent_ts").alias("last"))
                    .first()
                )
                assert gap and sent is not None
                assert sent.first.date() == burst == sent.last.date(), sent
                assert sent.last - sent.first < timedelta(hours=incident.hours), sent
            if day == arrival - timedelta(days=1):
                before = (
                    differing(contents(spark, late.root), contents(spark, on_time.root)),
                    differing(warehouse(late.warehouse_dsn), warehouse(on_time.warehouse_dsn)),
                )
            if day < arrival:
                assert gap, f"{day}: the burst's events arrived before {arrival}"
            elif not gap:
                caught_up = day
                break
            day += timedelta(days=1)
        assert caught_up is not None, f"the late lake still lacked events on {last}: {missing}"
        lakes = (contents(spark, late.root), contents(spark, on_time.root))
        warehouses = (warehouse(late.warehouse_dsn), warehouse(on_time.warehouse_dsn))
    print(
        f"burst {burst}, arrival {arrival}, caught up {caught_up}; {len(took)} builds in "
        f"{sum(took):.0f} s; missing by day {missing}; differing before the arrival {before}; "
        f"S-SCH-06 {warned}",
        file=sys.stderr,
    )
    assert warned["on time"] == {}, warned
    assert list(warned["late"]) == [arrival] and warned["late"][arrival][0] == "warn", warned
    assert before is not None
    stale_lake, stale_warehouse = before
    assert "silver.scheduling_events" in stale_lake and stale_lake <= SCHEDULING, stale_lake
    assert stale_warehouse <= {"fct_interview", "fct_application_pipeline"}, stale_warehouse
    assert len(lakes[0]) == len(tables.SILVER) + len(gold.TABLES)
    assert differing(*lakes) == set()
    assert all(found is not None and found[0] > 0 for found in warehouses[0].values()), warehouses
    assert differing(*warehouses) == set()


@pytest.mark.parametrize("preset", ["tiny", pytest.param("dev", marks=pytest.mark.slow)])
def test_a_partial_hris_file_trips_the_circuit_breaker(preset: str, tmp_path: Path) -> None:
    config = load_config(BASE, preset)
    incident = config.incidents.hris_partial_file
    day = resolve_fraction(config.window, incident.at)  # its export keeps its first rows only
    after, later = day + timedelta(days=1), day + timedelta(days=2)
    assert later <= config.window.sim_end
    hold_back = (config.window.sim_end - day).days + 1  # land through the day before it
    first = f"daily-{day:%Y%m%d}"
    seen: dict[str, Gate] = {}
    with two_lakes(tmp_path, preset, "hris_partial_file", hold_back) as (partial, whole):
        for side in (partial, whole):
            side.run(day - timedelta(days=1), "bulk", "backfill").ok()
        spark = session()
        kept = published(spark, partial)  # the last good data, which consumers must keep

        # The day of the partial file: the silver gate stops its run before gold.
        for side in (partial, whole):
            side.tail(day)
        whole.run(day).ok()
        stopped = partial.run(day)
        assert stopped.failed == "dq-silver", stopped.last()
        seen[f"{day}"] = gate(spark, partial.root, first)
        assert seen[f"{day}"].blocking == ("S-HR-02", "S-HR-04"), seen
        rows, short = snapshot_rows(spark, whole.root, day), snapshot_rows(spark, partial.root, day)
        assert short == math.floor(rows * incident.keep_fraction), (rows, short)
        assert published(spark, partial) == kept
        assert run_status(partial.warehouse_dsn, first) == ("failed", "dq-silver")

        # The next day, before any correction: compared with the partial day, it stops too.
        for side in (partial, whole):
            side.tail(after)
        whole.run(after).ok()
        again = partial.run(after)
        assert again.failed == "dq-silver", again.last()
        seen[f"{after}"] = gate(spark, partial.root, f"daily-{after:%Y%m%d}")
        assert seen[f"{after}"].blocking == ("S-HR-02",), seen
        assert published(spark, partial) == kept

        # The full file lands as a revision. Clearing the latest run, which keeps its run id,
        # doesn't read it: each silver source finds that run finished and skips (ADR-0024).
        revision = snapshot_path(partial.root, day).with_name(f"employees_{day:%Y%m%d}_r2.csv.gz")
        shutil.copyfile(snapshot_path(whole.root, day), revision)
        cleared = partial.run(after)
        assert cleared.failed == "dq-silver", cleared.last()
        assert "already finished" in cleared.printed["silver-hris"], cleared.printed["silver-hris"]
        seen["cleared"] = gate(spark, partial.root, f"daily-{after:%Y%m%d}")
        assert seen["cleared"].blocking == ("S-HR-02",), seen
        assert snapshot_rows(spark, partial.root, day) == short
        assert published(spark, partial) == kept

        # A run under a run id of its own reads the revision, passes its gates and publishes
        # what the failed runs held back: here the latest day again, as `run pipeline --date`
        # runs it without --run-id (the next day's run reads it the same way).
        rerun = f"rerun-{after:%Y%m%d}"
        partial.run(after, run_id=rerun).ok()
        assert snapshot_rows(spark, partial.root, day) == rows
        caught_up = (
            differing(contents(spark, partial.root), contents(spark, whole.root)),
            differing(warehouse(partial.warehouse_dsn), warehouse(whole.warehouse_dsn)),
        )

        # Then the days go on as before.
        for side in (partial, whole):
            side.tail(later)
        whole.run(later).ok()
        partial.run(later).ok()
        lakes = (contents(spark, partial.root), contents(spark, whole.root))
        warehouses = (warehouse(partial.warehouse_dsn), warehouse(whole.warehouse_dsn))
        runs = (first, f"daily-{after:%Y%m%d}", rerun, f"daily-{later:%Y%m%d}")
        statuses = [run_status(partial.warehouse_dsn, run) for run in runs]
    print(
        f"partial file {day}: {short} of {rows} rows; not passing, by run: {seen}; "
        f"summaries {dict(zip(runs, statuses, strict=True))}",
        file=sys.stderr,
    )
    assert caught_up == (set(), set()), caught_up
    failed, passed = ("failed", "dq-silver"), ("success", None)
    assert statuses == [failed, failed, passed, passed], statuses
    assert len(lakes[0]) == len(tables.SILVER) + len(gold.TABLES)
    assert differing(*lakes) == set()
    assert all(found is not None and found[0] > 0 for found in warehouses[0].values()), warehouses
    assert differing(*warehouses) == set()
