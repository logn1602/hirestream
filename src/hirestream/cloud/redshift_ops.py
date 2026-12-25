"""What follows the load on Redshift (SPEC §12, §13, §15; ADR-0066): the warehouse gate's counts,
the metrics views, a run's summary, and the SQL the ground-truth check runs.

Each does what its Postgres counterpart in `hirestream.warehouse` does, with the same SQL and the
same results, through the Data API (`redshift`). A call to it is a transaction of its own, so
what must appear together goes in one batch: all of the views, and all of a run's summary.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any, Final

from hirestream.cloud.redshift import BATCH_LIMIT, DataApi, bind, literal
from hirestream.cloud.redshift import statements as split
from hirestream.cloud.redshift_load import apply_ddl
from hirestream.warehouse import metrics
from hirestream.warehouse.connect import Rows
from hirestream.warehouse.load import LoadError
from hirestream.warehouse.run_summary import SUCCESS, Published, Summary, dq_counts

SUMMARY_ROWS: Final = ("pipeline_run_steps", "pipeline_run_silver", "pipeline_run_quarantine")


def rows(api: DataApi) -> Rows:
    """The warehouse's `Rows`: a query with its `%s` arguments put in as literals."""

    def run(query: str, args: Sequence[Any] = ()) -> list[tuple[Any, ...]]:
        return api.query(bind(query, args))

    return run


def table_counts(api: DataApi, names: Iterable[str]) -> dict[str, int]:
    """Each gold table's rows in the warehouse, for X-04. The DDL goes first, so a table nothing
    was ever loaded into counts as 0 rows, which X-04 fails, instead of stopping the count."""
    apply_ddl(api)
    counts = " UNION ALL ".join(
        f"SELECT CAST({literal(n)} AS varchar(256)) AS table_name, count(*) AS n FROM gold.{n}"
        for n in names
    )
    return {str(name): int(n) for name, n in api.query(counts)}


def refresh_metrics(api: DataApi, folder: Path = metrics.METRICS) -> list[str]:
    """Apply the warehouse's DDL, then every metrics file in name order, in one transaction:
    readers see the old views or the new, never a mix. Returns the views."""
    apply_ddl(api)
    paths = metrics.files(folder)
    found = [s for p in paths for s in split(p.read_text(encoding="utf-8"))]
    if len(found) > BATCH_LIMIT:
        raise LoadError(
            f"{len(found)} statements in {folder}: the Data API runs at most {BATCH_LIMIT} in one "
            "transaction (ADR-0066)"
        )
    api.batch(found)
    return [metrics.view(p) for p in paths]


def with_earlier_states(
    api: DataApi, run_id: str, chain: Sequence[str], given: Mapping[str, str | None]
) -> dict[str, str | None]:
    """`given`, with the states of the steps a resumed run (`cloud pipeline --from`) left out.
    Such a step keeps the state the run's last summary published. If nothing was published, as
    when a lost sign-in stopped the run and its summary alike, a step before the first given one
    succeeded: a chain stops at the first step that fails, and the run was resumed after it."""
    first = min((chain.index(step) for step in given if step in chain), default=0)
    if not first:
        return dict(given)
    published = {
        str(step): str(state)
        for step, state in api.query(
            f"SELECT step, state FROM ops.pipeline_run_steps WHERE run_id = {literal(run_id)}"
        )
    }
    earlier: dict[str, str | None] = {
        step: published.get(step, SUCCESS) for step in chain[:first] if step not in given
    }
    return {**earlier, **given}


def publish_summary(api: DataApi, summary: Summary) -> Published:
    """Replace the run's summary in one transaction. The gates' counts come from the run's latest
    attempt per gate in `ops.dq_results`, read just before: only this run's commands write them."""
    run = summary.run_id
    warnings, failures = dq_counts(rows(api), run)
    steps = [
        f"DELETE FROM ops.{table} WHERE run_id = {literal(run)}"
        for table in (*SUMMARY_ROWS, "pipeline_runs")
    ]
    steps += _insert(
        "pipeline_run_steps",
        ("run_id", "position", "step", "state"),
        [(run, i, step, state) for i, (step, state) in enumerate(summary.steps, 1)],
    )
    steps += _insert(
        "pipeline_run_silver",
        ("run_id", "source", "table_name", "lines", "written", "duplicates", "quarantined"),
        [
            (run, c.source, c.table, c.lines, c.written, c.duplicates, c.quarantined)
            for c in summary.silver
        ],
    )
    steps += _insert(
        "pipeline_run_quarantine",
        ("run_id", "source", "table_name", "reason", "quarantined"),
        [(run, q.source, q.table, q.reason, q.lines) for q in summary.quarantine],
    )
    steps += _insert(
        "pipeline_runs",
        (
            "run_id",
            "logical_date",
            "mode",
            "status",
            "failed_step",
            "steps",
            "steps_succeeded",
            "dq_warnings",
            "dq_failures",
            "started_at",
            "finished_at",
        ),
        [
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
            )
        ],
    )
    api.batch(steps)
    return Published(summary, warnings, failures)


def _insert(table: str, columns: Sequence[str], values: Sequence[Sequence[Any]]) -> list[str]:
    """One INSERT of `values` into an ops table; none for no rows."""
    if not values:
        return []
    listed = ", ".join(f"({', '.join(literal(v) for v in row)})" for row in values)
    return [f"INSERT INTO ops.{table} ({', '.join(columns)}) VALUES {listed}"]
