"""`hirestream_backfill` (SPEC §15, ADR-0049): the lake rebuilt in bulk, up to a simulated day.

The same chain as `hirestream_daily`, a task per step of `hirestream run pipeline`, in bulk: the
extract takes a new ATS baseline, every silver source is rebuilt from all of its bronze, gold in
full, and the warehouse's tables are replaced. The run's logical date is the range's last day,
the day its gates judge: a freshly generated lake's `sim_end` (`make airflow-backfill
DATE=2025-03-31` at tiny). The range starts at the lake's first day, since a bulk rebuild reads
everything bronze holds.

What it builds equals what `hirestream_daily` builds day by day from the lake's first day to the
last day bronze holds (late deliveries land up to a week after `sim_end`), table for table:
`make equality` checks that at tiny (SPEC §15, §20; ADR-0049). Daily runs carry on from here.

- **One run id** for every task of a run, `backfill-<day>-<8 hex of the DAG run's id>`. Clearing
  the run reruns its tasks under the same id: silver and gold find their runs finished, the
  gates check again, and the load replaces the warehouse's tables. A run later on the same day
  rebuilds from bronze again under a run id of its own (`make airflow-backfill DATE=...
  RERUN=1`, ADR-0055), for the latest day only (ADR-0054).
- **`publish_run_summary`** is the run's teardown, as in `hirestream_daily` (ADR-0048).
"""

from __future__ import annotations

from airflow.sdk import DAG
from hirestream_common import DAG_DEFAULTS, FILTERS, day_chain

with DAG(
    dag_id="hirestream_backfill",
    description="The lake rebuilt in bulk, up to the simulated day of the run's logical date",
    schedule=None,
    user_defined_filters=FILTERS,
    doc_md=__doc__,
    **DAG_DEFAULTS,
):
    day_chain("backfill", "bulk")
