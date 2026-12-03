"""The smoke run (`hirestream run smoke`, `make smoke`; ADR-0037): the whole pipeline on one
preset, in a lake and databases of its own, every Spark job on the default 1 GB heap, measured.

Tests on small inputs passed while HRIS silver ran out of memory at dev and full (ADR-0023), so
the jobs' memory is checked on real sizes: at dev as work goes on, at full once per phase.

1. Two throwaway databases, one on the ATS server and one on the warehouse's, dropped at the
   end whatever happens. The stack's own `ats` and `warehouse` databases are never touched.
2. A lake under the work folder, with a random PII salt of its own.
3. The generator, the pipeline in bulk mode with gold split by table, and the ground-truth
   check, each measured (`pipeline.run`).
4. A report beside the GC logs (`report.md`, `report.json`); the lake is deleted unless kept.
"""

from __future__ import annotations

import json
import os
import secrets
import shutil
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, ExitStack, contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Final

from hirestream import pipeline
from hirestream.pipeline import Step, StepResult

Databases = Callable[[str, str], AbstractContextManager[str]]
CLEARED: Final = ("HIRESTREAM_SLACK_WEBHOOK",)  # a smoke never alerts anyone


@contextmanager
def throwaway_database(server: str, name: str) -> Iterator[str]:
    """A new database `name` on `server`'s Postgres, dropped afterwards even if connections to
    it remain; yields its connection string."""
    import psycopg
    from psycopg import sql
    from psycopg.conninfo import make_conninfo

    with psycopg.connect(server, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    try:
        yield make_conninfo(server, dbname=name)
    finally:
        with psycopg.connect(server, autocommit=True) as conn:
            drop = sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)")
            conn.execute(drop.format(sql.Identifier(name)))


@dataclass(frozen=True)
class SmokeRun:
    run_id: str
    preset: str
    day: date  # the run's logical date: the preset's last simulated day
    folder: Path  # the report and the GC logs
    lake: Path | None  # None once deleted
    planned: int  # steps in the chain
    results: Sequence[StepResult]

    @property
    def ok(self) -> bool:
        return len(self.results) == self.planned and all(r.ok for r in self.results)


def chain(
    preset: str, day: date, run_id: str, gold_tables: Sequence[str], *, config: Path,
    seed: int | None,
) -> list[Step]:  # fmt: skip
    """The generator, the pipeline in bulk with a step per gold table, then the ground truth."""
    seeded = () if seed is None else ("--seed", str(seed))
    generate = ("generate", "backfill", "--preset", preset, "--config", str(config), *seeded)
    return [
        Step("generate", (*generate, "--run-id", run_id), spark=False),
        *pipeline.steps(day, "bulk", run_id, gold_tables=gold_tables),
        Step(
            "ground-truth", ("metrics", "check-ground-truth", "--config", str(config)), spark=False
        ),
    ]


def run_smoke(
    preset: str,
    day: date,
    gold_tables: Sequence[str],
    *,
    config: Path,
    seed: int | None,
    work_dir: Path,
    keep: bool,
    ats_server: str,
    warehouse_server: str,
    environ: Mapping[str, str],
    on_start: Callable[[Step], None] | None = None,
    on_end: Callable[[StepResult], None] | None = None,
    execute: pipeline.Execute = pipeline.execute,
    databases: Databases | None = None,
    now: datetime | None = None,
) -> SmokeRun:
    """Run the smoke for `preset`'s last day `day`; see the module's docstring. `databases`
    (default: `throwaway_database`) makes each database the run uses."""
    make = databases or throwaway_database  # looked up now, so a test can replace it
    started = now or datetime.now(UTC)
    token = secrets.token_hex(3)
    run_id = f"smoke-{preset}-{started:%Y%m%dT%H%M%SZ}-{token}"
    folder = work_dir / run_id
    lake = folder / "lake"
    lake.mkdir(parents=True)
    todo = chain(preset, day, run_id, gold_tables, config=config, seed=seed)
    with ExitStack() as stack:
        ats = stack.enter_context(make(ats_server, f"hs_smoke_{token}_ats"))
        warehouse = stack.enter_context(make(warehouse_server, f"hs_smoke_{token}_wh"))
        env = {k: v for k, v in environ.items() if k not in CLEARED}
        env.update(
            HIRESTREAM_ENV="local",
            HIRESTREAM_LAKE_ROOT=str(lake),
            HIRESTREAM_ATS_DSN=ats,
            HIRESTREAM_WAREHOUSE_DSN=warehouse,
            HIRESTREAM_PII_SALT=secrets.token_hex(32),  # this lake's own: it hashes nothing real
        )
        results = pipeline.run(
            todo,
            env,
            gc_logs=folder / "gc",
            execute=execute,
            on_start=on_start,
            on_end=on_end,
        )
    smoke = SmokeRun(run_id, preset, day, folder, lake, len(todo), results)
    _write_report(smoke, started)
    if not keep:
        shutil.rmtree(lake)
        smoke = SmokeRun(run_id, preset, day, folder, None, len(todo), results)
    return smoke


def _write_report(smoke: SmokeRun, started: datetime) -> None:
    lines = [
        f"# Smoke run {smoke.run_id}",
        "",
        f"- Preset `{smoke.preset}`, run for {smoke.day} in bulk, "
        f"started {started:%Y-%m-%d %H:%M} UTC",
        f"- Host: {os.uname().sysname} {os.uname().machine}, {os.cpu_count()} CPUs",
        f"- Outcome: {'every step passed' if smoke.ok else 'stopped: a step failed'}",
        "",
        "```",
        *pipeline.table(smoke.results, measured=True),
        "```",
        "",
    ]
    (smoke.folder / "report.md").write_text("\n".join(lines), encoding="utf-8")
    data: dict[str, Any] = {
        "run_id": smoke.run_id,
        "preset": smoke.preset,
        "day": smoke.day.isoformat(),
        "ok": smoke.ok,
        "steps": [_step(r) for r in smoke.results],
    }
    text = json.dumps(data, indent=2) + "\n"
    (smoke.folder / "report.json").write_text(text, encoding="utf-8")


def _step(r: StepResult) -> dict[str, Any]:
    heap = r.heap
    return {
        "step": r.step.name,
        "command": r.step.shown(),
        "exit_code": r.exit_code,
        "seconds": round(r.seconds, 1),
        "max_rss_mib": None if r.max_rss_mib is None else round(r.max_rss_mib),
        "heap": None
        if heap is None
        else {
            "max_mib": heap.max_mib,
            "peak_after_gc_mib": heap.peak_after_gc_mib,
            "peak_after_old_gc_mib": heap.peak_after_old_gc_mib,
            "full_gcs": heap.full_gcs,
            "pauses": heap.pauses,
        },
    }
