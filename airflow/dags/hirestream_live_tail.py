"""`hirestream_live_tail` (SPEC §15, ADR-0052, ADR-0053): the lake's held-back days, landed as they
happen, each processed by `hirestream_daily`.

One task, `land`, runs `hirestream generate live-tail` in the scheduler. It replays the lake's
generator run, then lands a simulated day every `seconds_per_day` (by default the generator
config's one a minute) up to the simulated day of the run's logical date. For each day it lands
it triggers `hirestream_daily` for that day through Airflow's REST API, and after the window's
last day one for each later day its late lines arrive on, so the pipeline sees every line.
`hirestream_daily` runs one run at a time, so its runs wait in the queue and start in the order
the tail triggered them.

- **The lake:** a backfill that holds days back (`generate backfill --hold-back-days N`), built
  by `hirestream_backfill` for its last landed day.
- **Trigger it for the last day to land**, such as the window's end: `make airflow-live-tail
  DATE=2025-12-31`, or the UI with that logical date. A run without a logical date fails at once.
- **Retries and clears:** the task lands through its day, so a retry lands only what is left and
  a run whose days have all landed lands nothing. The tail triggers a day before the run's
  manifest records it, and names the day's run after the day and the generator run, so a tail
  that stops in between triggers the day again and Airflow keeps the one run.
- **Slots:** the tail holds one of the scheduler's two task slots while it runs, so the daily
  runs it starts run one task at a time until it ends (`AIRFLOW_PARALLELISM`).
"""

from __future__ import annotations

from airflow.sdk import DAG, Param
from hirestream_common import DAG_DEFAULTS, FILTERS, live_tail

with DAG(
    dag_id="hirestream_live_tail",
    description="Land the lake's held-back days as they happen, each processed by hirestream_daily",
    schedule=None,
    user_defined_filters=FILTERS,
    params={
        "seconds_per_day": Param(
            None,
            type=["null", "number"],
            minimum=0,
            description="Wall-clock seconds per simulated day. Empty: the generator config's "
            "live_tail.sim_days_per_wall_minute (one a minute). 0 lands them back to back.",
        )
    },
    doc_md=__doc__,
    **DAG_DEFAULTS,
):
    live_tail()
