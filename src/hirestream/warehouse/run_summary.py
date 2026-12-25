"""A pipeline run's summary (SPEC §15, ADR-0048): how each step of the run ended, what its silver
runs read, wrote and quarantined by reason, and its gates' latest results, in the warehouse's
`ops` tables. `hirestream run summary` writes it at the end of every run, failed or not:
`hirestream_daily`'s `publish_run_summary` task, and the last thing `run pipeline` does.

A run's steps and their states come from whoever ran them (Airflow's task states, or `run
pipeline`'s results). The silver counts come from the run records in each source's live version
(ADR-0024), the record named after the run id. The gates' counts come from `ops.dq_results`,
after the attempts the warehouse doesn't hold yet are copied in: a gate that stops a run is never
followed by a load, so without the copy its results would never reach the warehouse.

Publishing replaces the run's rows in one transaction, so a cleared run that runs again
republishes, and no reader sees half a summary. No Spark: the records are small JSON files.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Final

import psycopg

from hirestream.alerts import RUNBOOK
from hirestream.dq.records import run_counts
from hirestream.transforms.common import manifest, versions
from hirestream.warehouse.connect import Rows, rows
from hirestream.warehouse.gold_files import GoldLake

SUCCESS: Final = "success"
FAILED: Final = "failed"
UPSTREAM_FAILED: Final = "upstream_failed"  # Airflow's name for a task a failure kept from running
NOT_RUN: Final = "not_run"  # a step with no state at all
SOURCES: Final = ("scheduling", "jobboard", "ats", "hris")  # the manifest folders' names


class SummaryError(ValueError):
    """The states don't fit the run's chain."""


@dataclass(frozen=True)
class SilverCount:
    source: str
    table: str
    lines: int
    written: int
    duplicates: int
    quarantined: int


@dataclass(frozen=True)
class Quarantined:
    source: str
    table: str
    reason: str
    lines: int


@dataclass(frozen=True)
class Summary:
    run_id: str
    logical_date: date
    mode: str
    steps: tuple[tuple[str, str], ...]  # (step, state), in the chain's order
    started_at: datetime | None
    finished_at: datetime
    silver: tuple[SilverCount, ...] = ()
    quarantine: tuple[Quarantined, ...] = ()

    @property
    def status(self) -> str:
        return SUCCESS if all(state == SUCCESS for _, state in self.steps) else FAILED

    @property
    def failed_step(self) -> str | None:
        """The first step that failed; if none did (a run stopped from outside), the first that
        didn't succeed."""
        for wanted in (FAILED, None):
            for step, state in self.steps:
                if state != SUCCESS and (wanted is None or state == wanted):
                    return step
        return None

    @property
    def not_run(self) -> tuple[str, ...]:
        return tuple(s for s, state in self.steps if state in (UPSTREAM_FAILED, NOT_RUN))

    @property
    def succeeded(self) -> int:
        return sum(state == SUCCESS for _, state in self.steps)


@dataclass(frozen=True)
class Published:
    summary: Summary
    dq_warnings: int
    dq_failures: int


@dataclass(frozen=True)
class RunAlert:
    """The one alert for a failed run (SPEC §15): which step stopped it and what didn't run."""

    published: Published

    def text(self) -> str:
        s = self.published.summary
        state = dict(s.steps).get(s.failed_step or "", "")
        stopped = f"{s.failed_step} {state}" if s.failed_step else "no step failed"
        not_run = f"; not run: {', '.join(s.not_run)}" if s.not_run else ""
        dq = self.published.dq_failures
        failures = f"; {dq} DQ failure{'' if dq == 1 else 's'}" if dq else ""
        return (
            f"RUN FAILED {s.run_id} for {s.logical_date} ({s.mode}): {stopped}{not_run}{failures}"
            f" · {RUNBOOK}#a-failed-run"
        )


def parse_states(text: str) -> dict[str, str | None]:
    """`--states`: each step's state, as a JSON object."""
    try:
        given = json.loads(text)
    except json.JSONDecodeError as exc:
        raise SummaryError(f"not JSON: {exc}") from exc
    if not isinstance(given, dict) or not all(isinstance(v, str | None) for v in given.values()):
        raise SummaryError("want an object of step names to states")
    return given


def steps_of(chain: Sequence[str], states: Mapping[str, str | None]) -> tuple[tuple[str, str], ...]:
    """Each step of the chain with its state; a step `states` doesn't name has none (NOT_RUN)."""
    if unknown := sorted(set(states) - set(chain)):
        raise SummaryError(
            f"no step {', '.join(unknown)} in the run's chain: choose from {', '.join(chain)}"
        )
    return tuple((name, states.get(name) or NOT_RUN) for name in chain)


def silver_counts(
    lake: GoldLake, run_id: str
) -> tuple[tuple[SilverCount, ...], tuple[Quarantined, ...]]:
    """What the run's silver runs recorded, from each source's live version: a source the run
    didn't build (it failed, or never ran) has no record there and adds nothing."""
    counts: list[SilverCount] = []
    reasons: list[Quarantined] = []
    for source in SOURCES:
        folder = versions.live_key(lake, source, lake.paths.state("bronze_manifest", source))
        key = None if folder is None else manifest.record_key(folder, run_id)
        if key is None or not lake.exists(key):
            continue
        record = lake.read_json(key)
        for table, (lines, written, duplicates, quarantined) in run_counts(source, record):
            counts.append(SilverCount(source, table, lines, written, duplicates, quarantined))
            by_reason = record["counts"].get("quarantined")
            if isinstance(by_reason, Mapping):
                reasons.extend(
                    Quarantined(source, table, reason, int(n))
                    for reason, n in sorted(by_reason.items())
                    if n
                )
    return tuple(counts), tuple(reasons)


def publish(conn: psycopg.Connection[Any], summary: Summary) -> Published:
    """Replace the run's summary in one transaction; the gates' counts come from the run's
    latest attempt per gate in `ops.dq_results`."""
    run = summary.run_id
    with conn.transaction(), conn.cursor() as cur:
        for table in ("pipeline_run_steps", "pipeline_run_silver", "pipeline_run_quarantine"):
            cur.execute(f"DELETE FROM ops.{table} WHERE run_id = %s".encode(), (run,))
        cur.executemany(
            "INSERT INTO ops.pipeline_run_steps (run_id, position, step, state)"
            " VALUES (%s, %s, %s, %s)",
            [(run, i, step, state) for i, (step, state) in enumerate(summary.steps, 1)],
        )
        cur.executemany(
            "INSERT INTO ops.pipeline_run_silver"
            " (run_id, source, table_name, lines, written, duplicates, quarantined)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s)",
            [
                (run, c.source, c.table, c.lines, c.written, c.duplicates, c.quarantined)
                for c in summary.silver
            ],
        )
        cur.executemany(
            "INSERT INTO ops.pipeline_run_quarantine"
            " (run_id, source, table_name, reason, quarantined) VALUES (%s, %s, %s, %s, %s)",
            [(run, q.source, q.table, q.reason, q.lines) for q in summary.quarantine],
        )
        warnings, failures = dq_counts(rows(conn), run)
        cur.execute(
            _UPSERT_RUN,
            (
                run,
                summary.logical_date,
                summary.mode,
                summary.status,
                summary.failed_step,
                len(summary.steps),
                summary.succeeded,
                warnings,
                failures,
                summary.started_at,
                summary.finished_at,
            ),
        )
    return Published(summary, warnings, failures)


def dq_counts(rows: Rows, run_id: str) -> tuple[int, int]:
    """The run's DQ warnings and failures, from its latest attempt per gate."""
    warnings, failures = rows(_DQ_COUNTS, (run_id, run_id))[0]
    return int(warnings), int(failures)


def report(published: Published, attempts: int) -> list[str]:
    """What was published, as lines to print; `attempts` is the DQ attempts copied first."""
    s = published.summary
    lines = [f"steps: {s.succeeded} of {len(s.steps)} succeeded"]
    if s.not_run:
        lines.append(f"not run: {', '.join(s.not_run)}")
    for c in s.silver:
        reasons = ", ".join(
            f"{q.reason} {q.lines:,}"
            for q in s.quarantine
            if (q.source, q.table) == (c.source, c.table)
        )
        lines.append(
            f"silver {c.table}: {c.lines:,} lines, {c.written:,} written, {c.duplicates:,} "
            f"duplicates, {c.quarantined:,} quarantined{f' ({reasons})' if reasons else ''}"
        )
    w, f = published.dq_warnings, published.dq_failures
    lines.append(
        f"dq: {w} warning{'' if w == 1 else 's'}, {f} failure{'' if f == 1 else 's'} (the latest "
        f"attempt per gate); {attempts} attempt{'' if attempts == 1 else 's'} copied"
    )
    lines.append("published: ops.pipeline_runs")
    return lines


# The run's latest attempt per gate, as metrics.m11_dq_results takes it (attempts are UTC
# timestamps, so the greatest is the newest): its warnings and failures.
_DQ_COUNTS: Final = """
SELECT
    coalesce(sum(CASE WHEN r.status = 'warn' THEN 1 ELSE 0 END), 0),
    coalesce(sum(CASE WHEN r.status = 'fail' THEN 1 ELSE 0 END), 0)
FROM ops.dq_results AS r
JOIN (
    SELECT layer, max(attempt) AS attempt FROM ops.dq_results WHERE run_id = %s GROUP BY layer
) AS latest ON latest.layer = r.layer AND latest.attempt = r.attempt
WHERE r.run_id = %s
"""

_UPSERT_RUN: Final = b"""
INSERT INTO ops.pipeline_runs (run_id, logical_date, mode, status, failed_step, steps,
    steps_succeeded, dq_warnings, dq_failures, started_at, finished_at)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (run_id) DO UPDATE SET
    logical_date = EXCLUDED.logical_date, mode = EXCLUDED.mode, status = EXCLUDED.status,
    failed_step = EXCLUDED.failed_step, steps = EXCLUDED.steps,
    steps_succeeded = EXCLUDED.steps_succeeded, dq_warnings = EXCLUDED.dq_warnings,
    dq_failures = EXCLUDED.dq_failures, started_at = EXCLUDED.started_at,
    finished_at = EXCLUDED.finished_at
"""
