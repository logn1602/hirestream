# ADR-0048: Every run publishes its summary, as the DAG's teardown

- **Status:** Accepted
- **Date:** 2026-12-04
- **Task:** T3.2 (T3.2d)

## Context
- **SPEC §15:**
  - `hirestream_daily`'s chain ends in `publish_run_summary` (`ops.pipeline_runs`; alert on
    failure);
  - DAGs are thin wrappers over the CLI.
- **SPEC §11:** the warehouse's `ops` schema holds `dq_results`, `pipeline_runs` and
  `load_audit`.
- **SPEC §13:** M11 includes the quarantine rate by reason.
- **Earlier ADRs left this to T3.2:**
  - ADR-0033 left `ops.pipeline_runs` to its writer, since what a summary holds is that task's
    design;
  - ADR-0035 and ADR-0036 left M11's quarantine by reason waiting for it.
- **ADR-0046:** one run id per DAG run, and every task's trigger rule is `all_success`.
- **Airflow 3.4, read in the image:**
  - A run's state comes from its leaf tasks.
  - An `all_success` task never runs after a failure. An `all_done` leaf that succeeds would
    mark a failed run successful.
  - A teardown task (`as_teardown()`):
    - runs once every upstream task has ended, in any state (its trigger rule is
      `all_done_setup_success`);
    - is left out of the run's state.
    - **`on_failure_fail_dagrun=True` doesn't only make a teardown's failure fail the run.**
      Airflow judges a run by its "effective leaves". A task whose downstream holds a teardown
      that counts is no longer a leaf. A teardown downstream of every task therefore becomes the
      only leaf, and its success marks a failed run successful. Found while testing: a run
      whose `ingest_hris` failed ended in success.
  - A running task can read the run's task states through `ti.get_task_states(dag_id,
    run_ids)`, also from a template.
- **Silver run records (ADR-0024, ADR-0031)** count each run's lines, rows written,
  duplicates, and quarantined lines by reason code. They sit in the source's live version,
  named after the run id.
- **A gate that fails stops the run before the load.** The load is what copied DQ attempts into
  `ops.dq_results` (ADR-0033), so a run's blocking failure never reached the warehouse, nor
  Pipeline Health.

## Decision
1. **`hirestream run summary --date D --mode M --run-id R --states JSON [--started-at T]`**
   publishes a run's summary. It needs no Spark, only the warehouse and the local lake's JSON
   records. It:
   - copies into `ops.dq_results` the recorded DQ attempts the warehouse lacks, so a gate that
     stopped the run is in the warehouse too;
   - reads the run's silver records from each source's live version;
   - replaces the run's rows in one transaction, so a run that is cleared and runs again
     republishes, and no reader sees half a summary;
   - sends one alert when the run failed (console, and Slack when configured), naming the step
     that stopped it, what didn't run, its DQ failures, and the RUNBOOK's "A failed run". The
     gates still alert their own checks.
   - Exit codes: 0 once published, whatever the run's status; 1 when it can't publish.
2. **Four `ops` tables** (`sql/ddl/postgres/005_pipeline_runs.sql`):
   - `ops.pipeline_runs`: one row per run. It holds:
     - logical date and mode;
     - status (`success` only when every step succeeded);
     - the failed step (the first that failed, or if none did, the first that didn't succeed);
     - steps and steps succeeded;
     - the gates' warnings and failures, from the latest attempt per gate;
     - started and finished.
   - `ops.pipeline_run_steps`: every step of the chain, in order, with its state. Airflow's
     names are used: `success`, `failed`, `upstream_failed`; `not_run` when there is no state.
   - `ops.pipeline_run_silver`: each silver table a run built, with lines, written, duplicates
     and quarantined, as ADR-0031's `state.silver_runs` counts them.
   - `ops.pipeline_run_quarantine`: its quarantined lines by reason, one row per reason that
     has any.
3. **In `hirestream_daily`, `publish_run_summary` is the run's teardown,** downstream of every
   task:
   - It runs after a failure, and its success leaves a failed run failed: `metrics`, the
     chain's last step, stays the leaf that decides the run's state.
   - It doesn't set `on_failure_fail_dagrun`. A summary that can't be published shows as a
     failed task, and the run keeps the chain's state. CI's `airflow` job checks the summary's
     row after every run, so a broken summary still fails CI.
   - Its states come from `ti.get_task_states` through the `step_states` filter: each task
     id with hyphens, its own task left out.
   - Its start time comes from the DAG run.
   - Same retries as every task, and a 5-minute timeout.
4. **`run pipeline` always ends with the summary:**
   - the steps it ran are `success` or `failed`, and the steps a failure kept from running are
     `upstream_failed`;
   - it exits 1 when a step failed or the summary wasn't published;
   - `--step` runs one task's step and publishes nothing;
   - `run smoke` publishes nothing either, since it measures the chain.
5. **Alerts take any message with a `text()`:** the DQ alert, or the run's.
6. **M11:**
   - `metrics.m11_pipeline_runs`: each run with its seconds;
   - `metrics.m11_quarantine_by_reason`: quarantined lines over the lines read, per run, table
     and reason;
   - Pipeline Health gets the 14 newest runs, and for each of the 14 newest days, its latest
     run's quarantine rate by reason.
7. **Tests:**
   - unit: states, status, silver counts and the alert;
   - integration in CI: the publish, a republish, the gates' latest attempt, the views and
     cards, and the CLI alerting on a failed run;
   - the in-image DAG tests:
     - the teardown's wiring, and its command against the package's;
     - `metrics` as the only leaf that decides the run's state;
   - e2e-tiny: both runs' rows;
   - CI's `airflow` job checks the row after the DAG's run and after its clear. Then it runs a
     day whose HRIS export is empty: the run must end failed, with a summary that says
     `failed` at `ingest-hris`.
   - Locally the DAG ran in the scheduler against throwaway databases, once successful and
     twice failed: before and after the `on_failure_fail_dagrun` fix.

## Alternatives considered
- **A last task with `trigger_rule="all_done"`:** it runs after a failure, but as the run's
  only leaf its success would mark a failed run successful.
- **`on_failure_fail_dagrun=True`, so that a summary that can't publish fails the run:** it
  turns the teardown into the run's only leaf, so a failed run whose summary publishes ends in
  success (Context).
- **Airflow callbacks (`on_failure_callback`) to alert:** the logic would live in the DAG's
  Python, which can't import the package (ADR-0044). A local `run pipeline` would publish
  nothing.
- **Read Airflow's database or REST API from the package:** the package would depend on
  Airflow, and a local run has none. The states arrive as an argument instead.
- **A `jsonb` column of steps:** its keys have no order, and Redshift has no `jsonb`. A table
  can be queried, and ports.
- **Write the summary into the lake for the load to copy:** a failed run is exactly the one that
  doesn't reach the load.
- **An alert per failed task attempt:** the gates already alert each check, and a task retries
  twice, so one failure would alert three times. A run alerts once.

## Consequences
- **Pipeline Health shows the failure that stopped a run** as soon as the run ends, not after
  the next load.
- **A summary needs the warehouse.** If it is down, the teardown fails and retries, but the run
  keeps the chain's state. During a run the load would have failed on it first.
- **A summary holds the silver counts of the run's own records in the live version.** A later
  bulk rebuild publishes a new version without them, so a summary republished after that
  would show none. A run publishes at its end, so this doesn't happen in practice.
- **A bulk run reads every line of bronze,** so its quarantine rate is the history's, not a day's.
- **Phase 4 writes the same rows into Redshift.** These tables use nothing Redshift lacks.
- **The local Metabase gets the new cards at the next `make dashboards`.** The Pipeline Health
  screenshot predates them.
