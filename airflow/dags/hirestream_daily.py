"""`hirestream_daily` (SPEC §15, ADR-0046): one simulated day through the pipeline.

A run processes the day of its logical date, as `hirestream run pipeline --date <day>` does: a
task per step of that chain, each running `run pipeline --step <step>`, so the commands stay in
the package. The DAG has no schedule, because the simulation's days aren't the calendar's: a run
is triggered for a day (`make airflow-daily DATE=...`, or the UI with a logical date), and T3.4's
live tail will trigger one per simulated day. Airflow allows one run per logical date, and a
run triggered without one fails at once.

- **One run id** for every task of a run, `daily-<day>-<8 hex of the DAG run's id>`: the gates
  judge the silver runs that share it. Clearing the run reruns its tasks under the same id, so
  a silver or gold run that finished is skipped and a gate checks again under a new attempt.
- **`mode`:** `incremental`, the daily mode, or `bulk` for a freshly backfilled lake's first run.
- **Order:** the four silver sources run side by side, the ATS's after its extract and the
  HRIS's after its landing check (ADR-0047). Each gate is upstream of every step after it, so a
  blocking failure stops the run there (SPEC §12.1).
- **`publish_run_summary`** (ADR-0048) is the run's teardown: it waits for every other task and
  runs whatever happened to them, publishes the run's summary into the warehouse (each task's
  state, the silver counts, the gates' results) and alerts once if the run failed. A teardown
  doesn't decide the run's state: `metrics`, the chain's last step, still does, so a failed run
  stays failed. (`on_failure_fail_dagrun` would make the teardown the run's only leaf, and its
  success would mark a failed run successful.)
"""

from __future__ import annotations

from datetime import timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, chain
from hirestream_common import DAG_DEFAULTS, FILTERS, hirestream

DAY = "{{ dag_run.logical_date | simulated_day }}"
# Every task's state in this run, read when the summary renders, after the others have ended.
STATES = (
    "{{ ti.get_task_states(dag_id=dag.dag_id, run_ids=[run_id])"
    " | step_states(run_id, ti.task_id) }}"
)
RUN_ID = 'daily-{{ dag_run.logical_date | simulated_day("%Y%m%d") }}-{{ run_id | run_hash }}'
SILVER_SOURCES = ("scheduling", "jobboard", "ats", "hris")  # hirestream.pipeline's
# About five times each step's longest bulk run at full (ADR-0039): silver-jobboard took 5 min
# 22 s, the load 5 min 20 s, gold's tables 3 min 30 s together, the silver gate 63 s.
TIMEOUT_MINUTES = {"ingest": 15, "silver": 30, "dq": 15, "gold": 30, "load": 30, "metrics": 5}
SUMMARY_TIMEOUT = timedelta(minutes=5)


def step(name: str) -> BashOperator:
    """The task for the chain's step `name`, called `name` with underscores."""
    return hirestream(
        name.replace("-", "_"),
        "run", "pipeline", "--date", DAY, "--mode", "{{ params.mode }}",
        "--run-id", RUN_ID, "--step", name,
        timeout=timedelta(minutes=TIMEOUT_MINUTES[name.split("-")[0]]),
    )  # fmt: skip


with DAG(
    dag_id="hirestream_daily",
    description="One simulated day through the pipeline: the day of the run's logical date",
    schedule=None,
    params={
        "mode": Param(
            "incremental",
            type="string",
            enum=["incremental", "bulk"],
            description="bulk rebuilds every layer, for a freshly backfilled lake's first run",
        )
    },
    user_defined_filters=FILTERS,
    doc_md=__doc__,
    **DAG_DEFAULTS,
):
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
        "publish_run_summary",
        "run", "summary", "--date", DAY, "--mode", "{{ params.mode }}", "--run-id", RUN_ID,
        "--states", STATES, "--started-at", "{{ dag_run.start_date | utc }}",
        timeout=SUMMARY_TIMEOUT,
    )  # fmt: skip
    steps >> summary.as_teardown()
