# ADR-0055: A day runs again under a new run id, later on the same day

- **Status:** Accepted
- **Date:** 2026-12-06
- **Task:** T3.8

## Context
- **A clear keeps the run's id** (ADR-0046), so silver and gold find their runs finished and
  skip, and the run reads no bronze that landed after its silver tasks. A corrected source file
  waits for the next day's run (T3.6).
- **Publishing sooner meant leaving Airflow.** The RUNBOOK's way was `make airflow-cli
  ARGS="run pipeline --date D"`, a process in the scheduler's container:
  - the UI doesn't show it, and its steps don't retry;
  - nothing keeps it from running beside a daily run, since `max_active_runs` holds a DAG's
    runs, not the container's processes, and two runs of the chain at once are unsupported
    (ADR-0054).
- **Airflow 3.4 allows one run per DAG and logical date** (`dag_run_dag_id_logical_date_key`,
  read in the image).
- **`hirestream_daily` takes its day from the logical date's UTC date,** whatever its time of
  day (`simulated_day`), and its run id from the DAG run's id (ADR-0046).
- **The run register admits a new run for the latest day** (ADR-0054).
- **Shubh's call (2026-12-06):** yes to rerunning a day from Airflow under a new run id, a small
  param or DAG.

## Decision
1. **A rerun is a run of the same DAG later on the same day.** Airflow takes it as another
   logical date, and the DAG as the same simulated day. It gets a run id of its own, reads what
   has landed since, and publishes with a summary of its own. The DAGs don't change: the day
   already comes from the logical date's UTC date.
2. **`make airflow-daily DATE=D RERUN=1`** (`run-dag.sh --rerun`) triggers `hirestream_daily`
   with the logical date D at the current UTC time of day, and waits for it like any run.
   - Its DAG run id is `rerun__<D>__<UTC time>`.
   - A rerun at 00:00:00 moves to 00:00:01, since 00:00 is the day's first run.
   - `make airflow-backfill DATE=D RERUN=1` does the same for `hirestream_backfill`: a rebuild
     from bronze under a new run id, where the RUNBOOK used to delete the day's run first.
   - From the UI: Trigger DAG, with the logical date set to the day at a later time.
3. **`CLEAR=1` clears the day's latest run,** at any time of day, since only the latest run may
   run again (ADR-0054).
4. **Tests:**
   - the DAG tests render a run at 06:12:33 for the same day's commands under a run id of its
     own, for both DAGs;
   - CI's `airflow` job runs the window's last day again after the live tail and requires both
     of that day's summaries to show success, 12 of 12 steps.

## Alternatives considered
- **A second DAG with a day param** (`hirestream_rerun`): `max_active_runs` holds one DAG's
  runs, so a rerun could start beside a daily run. The register would then refuse whichever
  registered first, midway, after its first steps had written.
- **A `day` param on `hirestream_daily`, triggered at any logical date:** the grid would place
  the run by the date of the trigger instead of its day's, and a run's day would come from two
  places.
- **Deleting the day's run and triggering it again:** the run's history and logs go with it.
- **`run pipeline` through `make airflow-cli`:** outside Airflow's runs, as above. It stays the
  way on a laptop without Airflow.

## Consequences
- **The grid shows a rerun beside its day's first run,** at the time it was triggered.
  `ops.pipeline_runs` keeps both, each under its run id; the later `started_at` is the rerun.
- **Only the latest day can run again.** A rerun of an earlier day is refused like any new run
  for it (ADR-0054).
- **A rerun waits** for a daily run that is going (`max_active_runs=1`), and the live tail's next
  day waits for the rerun.
- **The live tail's runs keep 00:00** and their own run ids, so a rerun never takes a day's first
  run's place, and the tail's retries still find their own runs (ADR-0053).

## References
- SPEC §15; ADR-0046, ADR-0049, ADR-0053, ADR-0054; RUNBOOK "A day through Airflow", "A refused
  run".
