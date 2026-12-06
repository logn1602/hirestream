"""What every HireStream DAG shares (SPEC §15, ADR-0044).

A task runs one `hirestream` command: the CLI from the image's own virtualenv, in
`HIRESTREAM_HOME`. Airflow's Python never imports the package, so the DAGs hold no pipeline
logic. Each task retries twice with exponential backoff and has a timeout of its own, and a DAG
runs one run at a time.

`day_chain` builds the tasks of `hirestream_daily` (incremental) and `hirestream_backfill`
(bulk): a task per step of `hirestream run pipeline` for the day of the run's logical date, and
the run's summary as its teardown (ADR-0046, ADR-0048, ADR-0049). `live_tail` builds
`hirestream_live_tail`'s one task (ADR-0053).
"""

from __future__ import annotations

import hashlib
import json
import os
import shlex
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import chain
from airflow.sdk.exceptions import AirflowFailException

HOME = os.environ.get("HIRESTREAM_HOME", "/opt/hirestream")
RETRIES = 2
RETRY_DELAY = timedelta(minutes=1)
BACKOFF = 2.0  # each wait doubles: 1 minute, then 2 (Airflow 3 takes the multiplier)
MAX_RETRY_DELAY = timedelta(minutes=10)

DEFAULT_ARGS: dict[str, Any] = {
    "owner": "hirestream",
    "retries": RETRIES,
    "retry_delay": RETRY_DELAY,
    "retry_exponential_backoff": BACKOFF,
    "max_retry_delay": MAX_RETRY_DELAY,
}
DAG_DEFAULTS: dict[str, Any] = {
    "default_args": DEFAULT_ARGS,
    "max_active_runs": 1,
    "catchup": False,
    "tags": ["hirestream"],
}


def run_hash(run_id: str) -> str:
    """Eight hex digits of a DAG run's id. A run's tasks, retries and clears included, share
    them, and two runs don't, even after Airflow's database is reset, since Airflow's id holds
    the moment it was triggered (ADR-0046)."""
    return hashlib.sha256(run_id.encode()).hexdigest()[:8]


def simulated_day(logical_date: datetime | None, form: str = "%Y-%m-%d") -> str:
    """The simulated day a run processes: its logical date's, in UTC (ADR-0046), at any time of
    day, so a run later on the same day processes it again under a run id of its own (ADR-0055).
    Airflow 3 can trigger a run without one; such a run fails as its first tasks render, without
    retries, since there is no day to process."""
    if logical_date is None:
        raise AirflowFailException(
            "this DAG runs for a simulated day: trigger it with a logical date, such as "
            "2025-03-31T00:00:00+00:00 (make airflow-daily DATE=2025-03-31, or "
            "make airflow-backfill DATE=2025-03-31)"
        )
    return logical_date.astimezone(UTC).strftime(form)


def step_states(found: Mapping[str, Mapping[str, str | None]], run_id: str, own: str) -> str:
    """The run's task states as `hirestream run summary --states` takes them (ADR-0048): JSON of
    each step, a task's id with hyphens, to its state; the summary's own task left out. `found`
    is what `ti.get_task_states(run_ids=[run_id])` returns, by run id then task id."""
    tasks = found.get(run_id, {})
    states = {task.replace("_", "-"): state for task, state in tasks.items() if task != own}
    return json.dumps(dict(sorted(states.items())), separators=(",", ":"))


def utc(moment: datetime) -> str:
    """A moment as ISO-8601 in UTC, such as a DAG run's start."""
    return moment.astimezone(UTC).isoformat().replace("+00:00", "Z")


def pace(seconds_per_day: float | None) -> str:
    """The live tail's `--seconds-per-day` for the run's param, or nothing, which leaves the
    pace to the generator's config (one simulated day a minute). The param's schema makes it a
    number, so its rendering is safe in a shell."""
    if seconds_per_day is None:
        return ""
    return f" --seconds-per-day {float(seconds_per_day)!r}"


# A DAG's user_defined_filters
FILTERS: dict[str, Any] = {
    "pace": pace,
    "run_hash": run_hash,
    "simulated_day": simulated_day,
    "step_states": step_states,
    "utc": utc,
}


def hirestream(
    task_id: str, *args: str, timeout: timedelta, options: str = "", **kwargs: Any
) -> BashOperator:
    """A task that runs `hirestream <args>`, each argument quoted. An argument may be a Jinja
    template, such as `{{ ds }}`: Airflow renders it inside the quotes. `options` is appended
    unquoted, for a template whose filter renders whole options or none, such as `pace`."""
    return BashOperator(
        task_id=task_id,
        bash_command=" ".join(["hirestream", *(shlex.quote(arg) for arg in args)]) + options,
        cwd=HOME,
        execution_timeout=timeout,
        skip_on_exit_code=None,  # exit 99 would skip the task: any failure is a failure here
        **kwargs,
    )


# ------------------------------------------------------------------ the daily chain

DAY = "{{ dag_run.logical_date | simulated_day }}"
# Every task's state in this run, read when the summary renders, after the others have ended.
STATES = (
    "{{ ti.get_task_states(dag_id=dag.dag_id, run_ids=[run_id])"
    " | step_states(run_id, ti.task_id) }}"
)
SILVER_SOURCES = ("scheduling", "jobboard", "ats", "hris")  # hirestream.pipeline's
# About five times each step's longest bulk run at full (ADR-0039): silver-jobboard took 5 min
# 22 s, the load 5 min 20 s, gold's tables 3 min 30 s together, the silver gate 63 s.
TIMEOUT_MINUTES = {"ingest": 15, "silver": 30, "dq": 15, "gold": 30, "load": 30, "metrics": 5}
SUMMARY = "publish_run_summary"
SUMMARY_TIMEOUT = timedelta(minutes=5)


def run_id_template(kind: str) -> str:
    """The hirestream run id every task of a DAG run renders: `<kind>-<day>-<8 hex of Airflow's
    run id>`, such as `daily-20250331-1a2b3c4d` (ADR-0046)."""
    day = '{{ dag_run.logical_date | simulated_day("%Y%m%d") }}'
    return f"{kind}-{day}-{{{{ run_id | run_hash }}}}"


def day_chain(kind: str, mode: str) -> list[BashOperator]:
    """The package's chain for the day of the run's logical date, inside a DAG's context: a task
    per step, each running `hirestream run pipeline --step <step>` in `mode`, called after its
    step with underscores (`silver_ats` runs `silver-ats`), and `publish_run_summary` as the
    run's teardown. Returns the steps' tasks, in the chain's order.

    The four silver sources run side by side, the ATS's after its extract and the HRIS's after its
    landing check (ADR-0047). Each gate is upstream of every step after it, so a blocking failure
    stops the run there (SPEC §12.1). The summary waits for every step and runs whatever happened
    to them; a teardown doesn't decide the run's state, so `metrics`, the chain's last step,
    still does. (`on_failure_fail_dagrun` would make the teardown the run's only leaf, and its
    success would mark a failed run successful: ADR-0048.)
    """
    run_id = run_id_template(kind)

    def step(name: str) -> BashOperator:
        return hirestream(
            name.replace("-", "_"),
            "run", "pipeline", "--date", DAY, "--mode", mode, "--run-id", run_id, "--step", name,
            timeout=timedelta(minutes=TIMEOUT_MINUTES[name.split("-")[0]]),
        )  # fmt: skip

    ingest_ats, ingest_hris = step("ingest-ats"), step("ingest-hris")
    silver = [step(f"silver-{source}") for source in SILVER_SOURCES]
    ingest_ats >> silver[SILVER_SOURCES.index("ats")]
    ingest_hris >> silver[SILVER_SOURCES.index("hris")]
    dq_silver = step("dq-silver")
    silver >> dq_silver
    after = [step(name) for name in ("gold", "dq-gold", "load", "dq-warehouse", "metrics")]
    chain(dq_silver, *after)
    steps = [ingest_ats, ingest_hris, *silver, dq_silver, *after]
    summary = hirestream(
        SUMMARY,
        "run", "summary", "--date", DAY, "--mode", mode, "--run-id", run_id,
        "--states", STATES, "--started-at", "{{ dag_run.start_date | utc }}",
        timeout=SUMMARY_TIMEOUT,
    )  # fmt: skip
    steps >> summary.as_teardown()
    return steps


# ------------------------------------------------------------------ the live tail

DAILY = "hirestream_daily"
# 700 simulated days at one a minute: any preset's whole window, the replay at full included.
LIVE_TAIL_TIMEOUT = timedelta(hours=12)


def live_tail() -> BashOperator:
    """`hirestream_live_tail`'s task, `land`: the lake's held-back days up to the day of the
    run's logical date, one every `params.seconds_per_day`, each triggering `hirestream_daily`
    for that day, and the window's last day one for each later day its late lines arrive on
    (ADR-0053). A retry lands only what is left: the tail takes the day to land through."""
    return hirestream(
        "land",
        "generate", "live-tail", "--through", DAY, "--trigger-dag", DAILY,
        timeout=LIVE_TAIL_TIMEOUT,
        options="{{ params.seconds_per_day | pace }}",
    )  # fmt: skip
