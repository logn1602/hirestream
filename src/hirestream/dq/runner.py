"""Run one gate's checks and record what they found (SPEC §12.1, ADR-0030).

Every run writes its results to `ops/dq_results/<run_id>/<layer>/<attempt>/`, one Parquet file
in RESULT_SCHEMA, and then `state/dq_runs/<run_id>/<layer>/<attempt>.json`, the record that says
the results are complete. Nothing is overwritten: a retried gate, such as an Airflow retry after
silver was fixed, checks again under a new attempt, the time it started, and readers take a run's
latest recorded attempt.
"""

from __future__ import annotations

import functools
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any, Final

from pyspark.sql import DataFrame

from hirestream.dq import checks, tables
from hirestream.dq.spec import RESULT_SCHEMA, CheckSpec, Layer, Result
from hirestream.transforms.common.lake import Lake

RESULTS: Final = "dq_results"  # under ops/
RUNS: Final = "dq_runs"  # under state/
RECORD_VERSION: Final = 1
ATTEMPT_FORMAT: Final = "%Y%m%dT%H%M%S%fZ"


@dataclass(frozen=True)
class DqRun:
    run_id: str
    layer: Layer
    attempt: str
    results: tuple[Result, ...]
    record: dict[str, Any]

    @property
    def blocked(self) -> tuple[Result, ...]:
        """The blocking checks that failed: what runs after this gate must not."""
        return tuple(r for r in self.results if r.blocks)


def run(
    lake: Lake,
    specs: Sequence[CheckSpec],
    *,
    layer: Layer,
    run_id: str,
    as_of: datetime,
    window: Callable[[], tuple[date, date]],
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    provided: Mapping[str, DataFrame] | None = None,
) -> DqRun:
    """Run `specs`' checks of `layer` against the live tables, and any tables the caller
    `provided` (the warehouse's counts). Raises DqInputError, before any check runs, if a table
    they read is neither live nor provided: a gate with missing inputs has nothing to pass."""
    provided = {} if provided is None else provided
    chosen = [s for s in specs if s.layer == layer]
    needed = dict.fromkeys(name for s in chosen for name in s.reads)
    if missing := [n for n in needed if n not in provided and not tables.is_live(lake, n)]:
        them = "it" if len(missing) == 1 else "them"
        raise tables.DqInputError(
            f"no live version of {', '.join(missing)}: build {them} before checking the gate"
        )
    started = clock()
    attempt = started.astimezone(UTC).strftime(ATTEMPT_FORMAT)
    ctx = checks.Context(lake, as_of, functools.cache(window), run_id, provided)
    results = []
    for spec in chosen:
        outcome = checks.measure(spec, ctx.read(spec.table), ctx)
        status, threshold = checks.status(spec, outcome)
        results.append(
            Result(
                spec,
                status,
                outcome.observed,
                threshold,
                outcome.sample,
                outcome.partition,
                clock(),
            )
        )
    key = results_key(lake, run_id, layer, attempt)
    lake.write_new_parquet(_frame(lake, run_id, results), key, sort_by=("check_id", "table"))
    statuses = Counter(r.status for r in results)
    record = {
        "record_version": RECORD_VERSION,
        "run_id": run_id,
        "layer": layer,
        "attempt": attempt,
        "as_of": _iso(as_of),
        "logical_date": ctx.logical_date.isoformat(),
        "started_at": _iso(started),
        "finished_at": _iso(clock()),
        "results": key,
        "checks": len(results),
        "status": {s: statuses[s] for s in ("pass", "warn", "fail")},
        "blocking_failures": [
            {"check_id": r.spec.id, "table": r.spec.table} for r in results if r.blocks
        ],
    }
    lake.write_new_json(record_key(lake, run_id, layer, attempt), record)
    return DqRun(run_id, layer, attempt, tuple(results), record)


def results_key(lake: Lake, run_id: str, layer: str, attempt: str) -> str:
    return lake.paths.ops(RESULTS, run_id, layer, attempt)


def record_key(lake: Lake, run_id: str, layer: str, attempt: str) -> str:
    return lake.paths.state(RUNS, run_id, layer, f"{attempt}.json")


def _frame(lake: Lake, run_id: str, results: Sequence[Result]) -> DataFrame:
    rows = [
        (
            run_id,
            r.spec.id,
            r.spec.layer,
            r.spec.table,
            r.partition,
            r.status,
            r.observed,
            r.threshold,
            f"[{','.join(r.sample)}]" if r.sample else None,
            r.executed_at,
        )
        for r in results
    ]
    return lake.spark.createDataFrame(rows, RESULT_SCHEMA)


def _iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat().replace("+00:00", "Z")
