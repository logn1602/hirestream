"""`hirestream_daily` (SPEC §15, ADR-0046): one simulated day through the pipeline, incrementally.

A run processes the day of its logical date, as `hirestream run pipeline --date <day>` does: a
task per step of that chain, each running `run pipeline --step <step>`, so the commands stay in
the package. The DAG has no schedule, because the simulation's days aren't the calendar's: a run
is triggered for a day (`make airflow-daily DATE=...`, or the UI with a logical date), and
`hirestream_live_tail` triggers one for each day it lands (ADR-0053). Airflow allows one run per
logical date, and a run triggered without one fails at once. A run later on the same day is the
same simulated day under a run id of its own: that is how a day runs again and reads what has
landed since (`make airflow-daily DATE=... RERUN=1`, ADR-0055).

- **Incremental only:** each silver source processes what is new since its last run, and gold
  what silver touched. A freshly generated lake can start from its first day, or be built in
  bulk by `hirestream_backfill`, which gives the same tables (ADR-0049).
- **One run id** for every task of a run, `daily-<day>-<8 hex of the DAG run's id>`: the gates
  judge the silver runs that share it. Clearing the run reruns its tasks under the same id, so
  a silver or gold run that finished is skipped and a gate checks again under a new attempt.
  Only the latest run may run again, by a clear or later on its day (ADR-0054).
- **Order:** the four silver sources run side by side, the ATS's after its extract and the
  HRIS's after its landing check (ADR-0047). Each gate is upstream of every step after it, so a
  blocking failure stops the run there (SPEC §12.1).
- **`publish_run_summary`** (ADR-0048) is the run's teardown: it waits for every other task and
  runs whatever happened to them, publishes the run's summary into the warehouse (each task's
  state, the silver counts, the gates' results) and alerts once if the run failed. `metrics`,
  the chain's last step, still decides the run's state, so a failed run stays failed.
"""

from __future__ import annotations

from airflow.sdk import DAG
from hirestream_common import DAG_DEFAULTS, FILTERS, day_chain

with DAG(
    dag_id="hirestream_daily",
    description="One simulated day through the pipeline, incrementally: the run's logical date",
    schedule=None,
    user_defined_filters=FILTERS,
    doc_md=__doc__,
    **DAG_DEFAULTS,
):
    day_chain("daily", "incremental")
